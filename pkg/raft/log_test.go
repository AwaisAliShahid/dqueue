package raft

import (
	"testing"
)

func newTestLog() *Log {
	return NewLog(newMemStorage())
}

// --- LastIndex / LastTerm ---

func TestLog_InitiallyEmpty(t *testing.T) {
	l := newTestLog()
	if l.LastIndex() != 0 {
		t.Fatalf("expected LastIndex 0, got %d", l.LastIndex())
	}
	if l.LastTerm() != 0 {
		t.Fatalf("expected LastTerm 0, got %d", l.LastTerm())
	}
}

func TestLog_AppendUpdatesLastIndexAndTerm(t *testing.T) {
	l := newTestLog()

	if err := l.Append(
		LogEntry{Index: 1, Term: 1, Command: []byte("a")},
		LogEntry{Index: 2, Term: 3, Command: []byte("b")},
	); err != nil {
		t.Fatalf("unexpected Append error: %v", err)
	}

	if l.LastIndex() != 2 {
		t.Fatalf("expected LastIndex 2, got %d", l.LastIndex())
	}
	if l.LastTerm() != 3 {
		t.Fatalf("expected LastTerm 3, got %d", l.LastTerm())
	}
}

// --- GetEntry / GetTerm ---

func TestLog_GetEntry_OutOfRange_ReturnsNil(t *testing.T) {
	l := newTestLog()
	l.Append(LogEntry{Index: 1, Term: 1, Command: []byte("x")})

	entry, err := l.GetEntry(0)
	if err != nil || entry != nil {
		t.Fatalf("expected nil entry for index 0, got %v err=%v", entry, err)
	}
	entry, err = l.GetEntry(99)
	if err != nil || entry != nil {
		t.Fatalf("expected nil entry for index 99, got %v err=%v", entry, err)
	}
}

func TestLog_GetTerm(t *testing.T) {
	l := newTestLog()
	l.Append(
		LogEntry{Index: 1, Term: 2},
		LogEntry{Index: 2, Term: 5},
	)

	tests := []struct {
		index uint64
		want  uint64
	}{
		{0, 0},
		{1, 2},
		{2, 5},
		{99, 0},
	}
	for _, tt := range tests {
		got := l.GetTerm(tt.index)
		if got != tt.want {
			t.Errorf("GetTerm(%d) = %d, want %d", tt.index, got, tt.want)
		}
	}
}

// --- MatchTerm ---

func TestLog_MatchTerm(t *testing.T) {
	l := newTestLog()
	l.Append(
		LogEntry{Index: 1, Term: 1},
		LogEntry{Index: 2, Term: 3},
	)

	cases := []struct {
		index, term uint64
		want        bool
	}{
		{0, 0, true},  // sentinel: index 0 always matches term 0
		{1, 1, true},
		{1, 2, false}, // wrong term
		{2, 3, true},
		{2, 1, false},
		{3, 1, false}, // beyond log
	}
	for _, c := range cases {
		got := l.MatchTerm(c.index, c.term)
		if got != c.want {
			t.Errorf("MatchTerm(%d, %d) = %v, want %v", c.index, c.term, got, c.want)
		}
	}
}

// --- DeleteFrom ---

func TestLog_DeleteFrom_TruncatesLog(t *testing.T) {
	l := newTestLog()
	l.Append(
		LogEntry{Index: 1, Term: 1},
		LogEntry{Index: 2, Term: 1},
		LogEntry{Index: 3, Term: 2},
	)

	if err := l.DeleteFrom(2); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if l.LastIndex() != 1 {
		t.Fatalf("expected LastIndex 1 after delete, got %d", l.LastIndex())
	}
	if l.LastTerm() != 1 {
		t.Fatalf("expected LastTerm 1 after delete, got %d", l.LastTerm())
	}

	entry, _ := l.GetEntry(2)
	if entry != nil {
		t.Fatal("expected entry at index 2 to be deleted")
	}
}

func TestLog_DeleteFrom_AllEntries(t *testing.T) {
	l := newTestLog()
	l.Append(
		LogEntry{Index: 1, Term: 1},
		LogEntry{Index: 2, Term: 2},
	)

	l.DeleteFrom(1)

	if l.LastIndex() != 0 {
		t.Fatalf("expected empty log, LastIndex=%d", l.LastIndex())
	}
	if l.LastTerm() != 0 {
		t.Fatalf("expected LastTerm 0, got %d", l.LastTerm())
	}
}

// --- IsMoreUpToDate ---

func TestLog_IsMoreUpToDate_HigherTermWins(t *testing.T) {
	l := newTestLog()
	// Our log ends at term 2, index 5
	l.Append(
		LogEntry{Index: 1, Term: 1},
		LogEntry{Index: 2, Term: 2},
	)
	// Deliberately set lastIndex/lastTerm by appending more
	l.Append(LogEntry{Index: 3, Term: 2}, LogEntry{Index: 4, Term: 2}, LogEntry{Index: 5, Term: 2})

	// Candidate has term 3 > our term 2 → more up-to-date
	if !l.IsMoreUpToDate(0, 3) {
		t.Error("term 3 should be more up-to-date than our term 2")
	}

	// Candidate has term 1 < our term 2 → not more up-to-date
	if l.IsMoreUpToDate(100, 1) {
		t.Error("term 1 should not be more up-to-date than our term 2, even with higher index")
	}
}

func TestLog_IsMoreUpToDate_SameTerm_ComparesIndex(t *testing.T) {
	l := newTestLog()
	l.Append(
		LogEntry{Index: 1, Term: 2},
		LogEntry{Index: 2, Term: 2},
	)

	// Same term, higher index → more up-to-date
	if !l.IsMoreUpToDate(3, 2) {
		t.Error("index 3 should be more up-to-date than index 2 at same term")
	}

	// Same term, equal index → considered up-to-date
	if !l.IsMoreUpToDate(2, 2) {
		t.Error("same index same term should be considered up-to-date")
	}

	// Same term, lower index → not more up-to-date
	if l.IsMoreUpToDate(1, 2) {
		t.Error("index 1 should not be more up-to-date than index 2 at same term")
	}
}

func TestLog_IsMoreUpToDate_EmptyLogAlwaysAccepts(t *testing.T) {
	l := newTestLog()
	// Our log is empty; any non-empty log is at least as up-to-date
	if !l.IsMoreUpToDate(0, 0) {
		t.Error("empty candidate log should be accepted by empty voter log")
	}
	if !l.IsMoreUpToDate(1, 1) {
		t.Error("non-empty candidate log should beat empty voter log")
	}
}

// --- AppendIfNotConflicting ---

func TestLog_AppendIfNotConflicting_NewEntries(t *testing.T) {
	l := newTestLog()

	entries := []LogEntry{
		{Index: 1, Term: 1, Command: []byte("cmd1")},
		{Index: 2, Term: 1, Command: []byte("cmd2")},
	}

	lastIdx, ok, err := l.AppendIfNotConflicting(0, 0, entries)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !ok {
		t.Fatal("expected success appending new entries")
	}
	if lastIdx != 2 {
		t.Fatalf("expected lastIdx 2, got %d", lastIdx)
	}
	if l.LastIndex() != 2 {
		t.Fatalf("expected log LastIndex 2, got %d", l.LastIndex())
	}
}

func TestLog_AppendIfNotConflicting_ConflictTruncatesAndReplaces(t *testing.T) {
	l := newTestLog()

	// Existing log: three entries at term 1
	l.Append(
		LogEntry{Index: 1, Term: 1, Command: []byte("old1")},
		LogEntry{Index: 2, Term: 1, Command: []byte("old2")},
		LogEntry{Index: 3, Term: 1, Command: []byte("old3")},
	)

	// Leader sends entries for index 2+ at term 2 (conflict at index 2)
	newEntries := []LogEntry{
		{Index: 2, Term: 2, Command: []byte("new2")},
		{Index: 3, Term: 2, Command: []byte("new3")},
		{Index: 4, Term: 2, Command: []byte("new4")},
	}

	lastIdx, ok, err := l.AppendIfNotConflicting(1, 1, newEntries)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !ok {
		t.Fatal("expected success")
	}
	if lastIdx != 4 {
		t.Fatalf("expected lastIdx 4, got %d", lastIdx)
	}

	entry, _ := l.GetEntry(2)
	if string(entry.Command) != "new2" {
		t.Fatalf("expected 'new2' at index 2, got %q", entry.Command)
	}
	entry, _ = l.GetEntry(4)
	if string(entry.Command) != "new4" {
		t.Fatalf("expected 'new4' at index 4, got %q", entry.Command)
	}
}

func TestLog_AppendIfNotConflicting_MatchingEntriesSkipped(t *testing.T) {
	l := newTestLog()
	l.Append(
		LogEntry{Index: 1, Term: 1, Command: []byte("a")},
		LogEntry{Index: 2, Term: 1, Command: []byte("b")},
	)

	// Leader resends same entries plus one new
	entries := []LogEntry{
		{Index: 1, Term: 1, Command: []byte("a")},
		{Index: 2, Term: 1, Command: []byte("b")},
		{Index: 3, Term: 1, Command: []byte("c")},
	}

	lastIdx, ok, err := l.AppendIfNotConflicting(0, 0, entries)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !ok {
		t.Fatal("expected success")
	}
	if lastIdx != 3 {
		t.Fatalf("expected lastIdx 3, got %d", lastIdx)
	}
	if l.LastIndex() != 3 {
		t.Fatalf("expected log to have 3 entries, got %d", l.LastIndex())
	}
}

func TestLog_AppendIfNotConflicting_PrevLogMissing(t *testing.T) {
	l := newTestLog()
	// Log is empty; prevLogIndex=3 doesn't exist
	entries := []LogEntry{{Index: 4, Term: 1, Command: []byte("x")}}

	_, ok, err := l.AppendIfNotConflicting(3, 1, entries)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ok {
		t.Fatal("expected failure: prevLogIndex 3 not in log")
	}
}

func TestLog_AppendIfNotConflicting_PrevLogTermMismatch(t *testing.T) {
	l := newTestLog()
	l.Append(LogEntry{Index: 1, Term: 1})

	// We have term 1 at index 1, but prevLogTerm says term 2
	entries := []LogEntry{{Index: 2, Term: 2, Command: []byte("x")}}
	_, ok, err := l.AppendIfNotConflicting(1, 2, entries)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ok {
		t.Fatal("expected failure: prevLogTerm mismatch")
	}
}

func TestLog_AppendIfNotConflicting_EmptyEntries_Heartbeat(t *testing.T) {
	l := newTestLog()
	l.Append(LogEntry{Index: 1, Term: 1})

	// Heartbeat: no entries, prevLog matches
	lastIdx, ok, err := l.AppendIfNotConflicting(1, 1, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !ok {
		t.Fatal("expected heartbeat to succeed")
	}
	if lastIdx != 1 {
		t.Fatalf("expected lastIdx 1, got %d", lastIdx)
	}
}

// --- FindConflict ---

func TestLog_FindConflict_NoConflict(t *testing.T) {
	l := newTestLog()
	l.Append(
		LogEntry{Index: 1, Term: 1},
		LogEntry{Index: 2, Term: 2},
	)

	// Entries that all match
	conflict := l.FindConflict([]LogEntry{
		{Index: 1, Term: 1},
		{Index: 2, Term: 2},
	})
	if conflict != 0 {
		t.Fatalf("expected no conflict (0), got %d", conflict)
	}
}

func TestLog_FindConflict_DetectsConflict(t *testing.T) {
	l := newTestLog()
	l.Append(
		LogEntry{Index: 1, Term: 1},
		LogEntry{Index: 2, Term: 1},
	)

	// Entry at index 2 has wrong term
	conflict := l.FindConflict([]LogEntry{
		{Index: 1, Term: 1},
		{Index: 2, Term: 2}, // conflict here
	})
	if conflict != 2 {
		t.Fatalf("expected conflict at index 2, got %d", conflict)
	}
}

func TestLog_FindConflict_NewEntries_NoConflict(t *testing.T) {
	l := newTestLog()
	l.Append(LogEntry{Index: 1, Term: 1})

	// Index 2 and 3 are beyond our log → no conflict
	conflict := l.FindConflict([]LogEntry{
		{Index: 2, Term: 1},
		{Index: 3, Term: 1},
	})
	if conflict != 0 {
		t.Fatalf("expected no conflict for new entries, got %d", conflict)
	}
}
