package auth

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/cockroachdb/pebble"
	"golang.org/x/crypto/bcrypt"
)

var ErrAdminNotFound = errors.New("admin user not found")

// Store provides auth persistence on top of the shared Pebble database.
type Store struct {
	db     *pebble.DB
	vaults VaultAccess
	// cluster carries the replication + single-writer seams. Both zero on a
	// standalone server; see cluster.go.
	cluster clusterHooks

	revokedMu       sync.Mutex
	revokedSessions map[string]int64
	nowFn           func() time.Time

	revokeHookMu sync.RWMutex
	revokeHooks  map[any]func(principalKey, reason string)
}

func NewStore(db *pebble.DB) *Store {
	return &Store{
		db:              db,
		vaults:          VaultAccess{users: make(map[string]vaultUsers)},
		revokedSessions: make(map[string]int64),
		revokeHooks:     make(map[any]func(principalKey, reason string)),
	}
}

func (s *Store) SetClock(fn func() time.Time) {
	s.revokedMu.Lock()
	s.nowFn = fn
	s.revokedMu.Unlock()
}

func (s *Store) storeNow() time.Time {
	s.revokedMu.Lock()
	fn := s.nowFn
	s.revokedMu.Unlock()
	if fn != nil {
		return fn()
	}
	return time.Now()
}

func (s *Store) RegisterRevocationHook(owner any, fn func(principalKey, reason string)) {
	if s == nil || owner == nil {
		return
	}
	s.revokeHookMu.Lock()
	if s.revokeHooks == nil {
		s.revokeHooks = make(map[any]func(principalKey, reason string))
	}
	if fn == nil {
		delete(s.revokeHooks, owner)
	} else {
		s.revokeHooks[owner] = fn
	}
	s.revokeHookMu.Unlock()
}

func (s *Store) notifyPrincipalRevoked(principalKey, reason string) {
	if s == nil || principalKey == "" {
		return
	}
	s.revokeHookMu.RLock()
	if len(s.revokeHooks) == 0 {
		s.revokeHookMu.RUnlock()
		return
	}
	hooks := make([]func(string, string), 0, len(s.revokeHooks))
	for _, fn := range s.revokeHooks {
		hooks = append(hooks, fn)
	}
	s.revokeHookMu.RUnlock()
	for _, fn := range hooks {
		fn(principalKey, reason)
	}
}

func (s *Store) ValidateAdminSession(token string, secret []byte) error {
	now := s.storeNow()
	if _, err := ParseSessionTokenAt(token, secret, now); err != nil {
		return err
	}
	if s.IsAdminSessionRevoked(token) {
		return ErrSessionRevoked
	}
	return nil
}

func (s *Store) RevokeAdminSession(token string, secret []byte) (string, bool) {
	if s == nil || token == "" {
		return "", false
	}
	now := s.storeNow()
	claims, err := ParseSessionTokenAt(token, secret, now)
	if err != nil {
		return "", false
	}
	principal := AdminSessionPrincipal(token)
	nowUnix := now.Unix()
	s.revokedMu.Lock()
	if s.revokedSessions == nil {
		s.revokedSessions = make(map[string]int64)
	}
	for k, exp := range s.revokedSessions {
		if nowUnix >= exp {
			delete(s.revokedSessions, k)
		}
	}
	s.revokedSessions[principal] = claims.ExpiresAt.Unix()
	s.revokedMu.Unlock()
	s.notifyPrincipalRevoked(principal, "logout")
	return principal, true
}

func (s *Store) IsAdminSessionRevoked(token string) bool {
	if s == nil || token == "" {
		return false
	}
	principal := AdminSessionPrincipal(token)
	nowUnix := s.storeNow().Unix()
	s.revokedMu.Lock()
	defer s.revokedMu.Unlock()
	exp, ok := s.revokedSessions[principal]
	if !ok {
		return false
	}
	if nowUnix >= exp {
		delete(s.revokedSessions, principal)
		return false
	}
	return true
}

func (s *Store) RevokedAdminSessionCount() int {
	if s == nil {
		return 0
	}
	nowUnix := s.storeNow().Unix()
	s.revokedMu.Lock()
	defer s.revokedMu.Unlock()
	for k, exp := range s.revokedSessions {
		if nowUnix >= exp {
			delete(s.revokedSessions, k)
		}
	}
	return len(s.revokedSessions)
}

// CreateAdmin hashes the password and persists the admin user.
func (s *Store) CreateAdmin(username, password string) error {
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return fmt.Errorf("hash password: %w", err)
	}
	user := AdminUser{
		Username:  username,
		PassHash:  hash,
		CreatedAt: time.Now(),
	}
	data, err := json.Marshal(user)
	if err != nil {
		return fmt.Errorf("marshal admin: %w", err)
	}
	// Deliberately ungated: CreateAdmin is part of node-local bootstrap, which
	// runs before any cluster role exists (see Store.SetWriteGate). It is
	// replicated so a failover does not lose the admin record.
	return s.set(adminUserKey(username), data)
}

// ValidateAdmin returns nil if username/password are correct.
func (s *Store) ValidateAdmin(username, password string) error {
	data, closer, err := s.db.Get(adminUserKey(username))
	if err != nil {
		return fmt.Errorf("user not found")
	}
	defer closer.Close()

	var user AdminUser
	if err := json.Unmarshal(data, &user); err != nil {
		return fmt.Errorf("corrupt admin record: %w", err)
	}
	if err := bcrypt.CompareHashAndPassword(user.PassHash, []byte(password)); err != nil {
		return fmt.Errorf("invalid password")
	}
	return nil
}

// ChangeAdminPassword updates the password for an existing admin user.
func (s *Store) ChangeAdminPassword(username, newPassword string) error {
	// Cluster single-writer gate (#596). Bootstrap's MUNINN_ADMIN_PASSWORD seed
	// also calls this, but it runs before SetWriteGate is wired, so seeding a
	// node's own admin record at startup is unaffected.
	if err := s.refuseNonLeaderWrite(); err != nil {
		return err
	}
	key := adminUserKey(username)
	val, closer, err := s.db.Get(key)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return fmt.Errorf("%w: %s", ErrAdminNotFound, username)
		}
		return fmt.Errorf("read admin user: %w", err)
	}
	var u AdminUser
	if jsonErr := json.Unmarshal(val, &u); jsonErr != nil {
		closer.Close()
		return jsonErr
	}
	closer.Close()
	hash, err := bcrypt.GenerateFromPassword([]byte(newPassword), bcrypt.DefaultCost)
	if err != nil {
		return err
	}
	u.PassHash = hash
	encoded, err := json.Marshal(u)
	if err != nil {
		return err
	}
	return s.set(key, encoded)
}

// AdminExists returns true if at least one admin user has been created.
func (s *Store) AdminExists() bool {
	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: []byte{prefixAdminUser},
		UpperBound: []byte{prefixAdminUser + 1},
	})
	if err != nil {
		return false
	}
	defer iter.Close()
	return iter.First()
}
