package releasegate

import (
	"fmt"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/index/hnsw"
	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/storage"
	"github.com/stretchr/testify/require"
)

const samplesPerBatch = 200

type latencies []time.Duration

func (l latencies) report(b *testing.B, name string) {
	b.Helper()
	require.NotEmpty(b, l)
	slices.Sort(l)
	b.ReportMetric(float64(len(l)), name+"-N")
	for _, p := range []int{50, 95, 99, 100} {
		rank := (len(l)*p + 99) / 100
		b.ReportMetric(float64(l[rank-1])/float64(time.Millisecond), fmt.Sprintf("%s-p%d-ms", name, p))
	}
}

func BenchmarkV2SyncedWriteACK(b *testing.B) {
	v := newVault(b, storage.Options{Path: b.TempDir()})
	writes := make(latencies, samplesPerBatch)
	ctx := b.Context()
	var sequence uint64
	for b.Loop() {
		for i := range writes {
			input := storage.RememberInput{Concept: "quartzite", Content: fmt.Sprintf("quarry shipment %d", sequence)}
			start := time.Now()
			cmd, err := storage.PrepareRemember(input, v.clock)
			if err != nil {
				b.Fatal(err)
			}
			commit, err := v.store.Submit(ctx, v.write, cmd)
			writes[i] = time.Since(start)
			if err != nil || commit.Seq <= sequence {
				b.Fatalf("write %d, seq %d, error %v", i, commit.Seq, err)
			}
			sequence = commit.Seq
		}
	}
	writes.report(b, "ack")
}

func BenchmarkV2HealthyRecall(b *testing.B) {
	v := newVault(b, storage.Options{Path: b.TempDir(), GroupCommitDelay: -1})
	data := vectors(samplesPerBatch, 384)
	space := (codec.SpaceSpec{Provider: "local", Model: "sample", Dim: 384}).SpaceID()
	queries := make([]string, samplesPerBatch)
	for i := range queries {
		queries[i] = fmt.Sprintf("quartzite%04d", i)
		id := vectorID(i)
		v.remember(b, storage.RememberInput{ID: id, Concept: queries[i], Content: "quarry shipment", SpaceID: space, Embedding: data.Vectors[id]})
	}
	durations := make(latencies, samplesPerBatch)
	for b.Loop() {
		for i, query := range queries {
			id := vectorID(i)
			start := time.Now()
			view, err := v.store.Pin(b.Context(), v.read)
			if err != nil {
				b.Fatal(err)
			}
			lexical, lexErr := view.Keywords().Search(query, 10)
			semantic, _, vecErr := view.Vectors().ExactSearch(space, data.Vectors[id], 10, 0, true)
			closeErr := view.Close()
			durations[i] = time.Since(start)
			if lexErr != nil || vecErr != nil || closeErr != nil {
				b.Fatalf("recall %d: %v %v %v", i, lexErr, vecErr, closeErr)
			}
			if len(lexical) == 0 || lexical[0].ID != id || len(semantic) != 10 || semantic[0].ID != id {
				b.Fatalf("unexpected top result for %s", query)
			}
		}
	}
	durations.report(b, "recall")
}

func BenchmarkShutdown200SSEStreams(b *testing.B) {
	shutdown := make(latencies, samplesPerBatch)
	for b.Loop() {
		for i := range shutdown {
			shutdown[i] = shutdownStreams(b)
		}
	}
	shutdown.report(b, "shutdown")
}

func BenchmarkQueryEmbedFailover(b *testing.B) {
	logger := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	defer slog.SetDefault(logger)
	o := newOutage(b)
	var first, open latencies
	for b.Loop() {
		cold, warm := o.failover(b)
		first = append(first, cold)
		open = append(open, warm)
	}
	first.report(b, "first")
	open.report(b, "open")
}

func BenchmarkHNSW651x2560ExactAndRebuild(b *testing.B) {
	data := vectors(651, 2560)
	reg := newIndex(b, data)
	ctx := b.Context()
	ws := [8]byte{}
	exact := make(latencies, samplesPerBatch)
	var builds, searches, writes latencies
	for b.Loop() {
		for i := range exact {
			id := vectorID(i)
			start := time.Now()
			hits, _, stats, err := reg.SearchLive(ctx, ws, data.Vectors[id], 10, nil, 0)
			exact[i] = time.Since(start)
			if err != nil || !stats.ExactScan || len(hits) != 10 || hits[0].ID != id {
				b.Fatalf("exact query %d: %+v %v", i, stats, err)
			}
		}
		duration, traffic := measureGraphBuild(b, data, reg)
		builds = append(builds, duration)
		searches = append(searches, traffic.searches...)
		writes = append(writes, traffic.writes...)
	}
	exact.report(b, "exact")
	builds.report(b, "build")
	searches.report(b, "search")
	writes.report(b, "write")
}

type graphTraffic struct {
	searches, writes latencies
}

func measureGraphBuild(b *testing.B, data hnsw.VectorSnapshot, reg *hnsw.Registry) (time.Duration, graphTraffic) {
	b.Helper()
	ctx := b.Context()
	ws := [8]byte{}
	stop := make(chan struct{})
	ready := make(chan struct{})
	finished := make(chan error, 1)
	var traffic graphTraffic
	go func() {
		close(ready)
		for i := 0; ; i++ {
			select {
			case <-stop:
				finished <- nil
				return
			default:
			}
			id := vectorID(i % len(data.Vectors))
			vector := data.Vectors[id]
			start := time.Now()
			hits, err := reg.Search(ctx, ws, vector, 10)
			traffic.searches = append(traffic.searches, time.Since(start))
			if err != nil || len(hits) == 0 || hits[0].ID != id {
				finished <- fmt.Errorf("concurrent search %d: unexpected ranking or error %v", i, err)
				return
			}
			start = time.Now()
			err = reg.Insert(ctx, ws, id, vector)
			traffic.writes = append(traffic.writes, time.Since(start))
			if err != nil {
				finished <- err
				return
			}
		}
	}()
	<-ready
	start := time.Now()
	image, err := hnsw.Build(ctx, data, hnsw.Params{Space: ws, ForceGraphForTest: true})
	duration := time.Since(start)
	close(stop)
	trafficErr := <-finished
	require.NoError(b, err)
	defer image.Close()
	require.NoError(b, trafficErr)
	require.NotEmpty(b, traffic.searches)
	hits, _, stats, err := image.SearchLive(ctx, data.Vectors[vectorID(0)], 10, 0, nil, 0)
	require.NoError(b, err)
	require.False(b, stats.ExactScan)
	require.Len(b, hits, 10)
	return duration, traffic
}
