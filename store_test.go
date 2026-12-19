package main

import (
	"math"
	"strconv"
	"sync"
	"testing"
)

func TestStoreSetGet(t *testing.T) {
	st := NewStore()
	if _, ok := st.Get("name"); ok {
		t.Fatal("missing key reported as present")
	}
	st.Set("name", "mudit")
	if v, ok := st.Get("name"); !ok || v != "mudit" {
		t.Fatalf("got %q, %v", v, ok)
	}
	st.Set("name", "go") // overwrites
	if v, _ := st.Get("name"); v != "go" {
		t.Fatalf("overwrite failed: %q", v)
	}
}

// An empty value is a real value, not a missing key
func TestStoreEmptyValueIsNotMissing(t *testing.T) {
	st := NewStore()
	st.Set("k", "")
	v, ok := st.Get("k")
	if !ok || v != "" {
		t.Fatalf("got %q, %v; want empty string, true", v, ok)
	}
}

func TestStoreDeleteCountsOnlyExistingKeys(t *testing.T) {
	st := NewStore()
	st.Set("a", "1")
	st.Set("b", "2")

	if n := st.Delete("a", "nope", "b"); n != 2 {
		t.Fatalf("deleted %d, want 2", n)
	}
	if st.Len() != 0 {
		t.Fatalf("len %d, want 0", st.Len())
	}
	st.Set("a", "1")
	if n := st.Delete("a", "a"); n != 1 { // second "a" no longer exists
		t.Fatalf("deleted %d, want 1", n)
	}
}

func TestStoreExistsCountsDuplicates(t *testing.T) {
	st := NewStore()
	st.Set("a", "1")
	if n := st.Exists("a", "a", "nope"); n != 2 {
		t.Fatalf("got %d, want 2", n)
	}
}

func TestStoreIncr(t *testing.T) {
	st := NewStore()
	for want := int64(1); want <= 3; want++ {
		got, err := st.Incr("n")
		if err != nil || got != want {
			t.Fatalf("got %d, %v; want %d", got, err, want)
		}
	}
	if v, _ := st.Get("n"); v != "3" {
		t.Fatalf("stored %q, want \"3\"", v)
	}
	st.Set("neg", "-5")
	if got, _ := st.Incr("neg"); got != -4 {
		t.Fatalf("got %d, want -4", got)
	}
}

func TestStoreIncrRejectsNonIntegers(t *testing.T) {
	for _, v := range []string{"abc", "", " 5", "5 ", "1.5", "007", "+5", "-0", "9223372036854775808"} {
		st := NewStore()
		st.Set("k", v)
		if _, err := st.Incr("k"); err != ErrNotInteger {
			t.Errorf("value %q: got %v, want ErrNotInteger", v, err)
		}
		if got, _ := st.Get("k"); got != v {
			t.Errorf("value %q was modified to %q by a failed INCR", v, got)
		}
	}
}

func TestStoreIncrOverflow(t *testing.T) {
	st := NewStore()
	st.Set("k", strconv.FormatInt(math.MaxInt64, 10))
	if _, err := st.Incr("k"); err != ErrOverflow {
		t.Fatalf("got %v, want ErrOverflow", err)
	}
}

// Run with -race. Without the mutex this program is broken
// Go may even crash with "fatal error: concurrent map writes".
func TestStoreConcurrentUse(t *testing.T) {
	st := NewStore()
	var wg sync.WaitGroup
	for g := 0; g < 50; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				key := "k" + strconv.Itoa(i%10) // goroutines fight over 10 keys
				st.Set(key, strconv.Itoa(g))
				st.Get(key)
				st.Exists(key, "other")
				st.Len()
				if i%7 == 0 {
					st.Delete(key)
				}
			}
		}(g)
	}
	wg.Wait()
}

// Locking each step separately is not enough
// the whole read-modify-write must be one critical section, or increments get lost
func TestStoreIncrIsAtomic(t *testing.T) {
	st := NewStore()
	const goroutines, each = 100, 100
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				if _, err := st.Incr("n"); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	want := strconv.Itoa(goroutines * each)
	if v, _ := st.Get("n"); v != want {
		t.Fatalf("counter is %q, want %q: increments were lost", v, want)
	}
}
