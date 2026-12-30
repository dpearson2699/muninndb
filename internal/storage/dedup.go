package storage

type DuplicateCluster struct {
	Survivor   *Engram
	Duplicates []*Engram
}

type DuplicateMerge struct {
	Archived int
	Tags     *TagChange
}
