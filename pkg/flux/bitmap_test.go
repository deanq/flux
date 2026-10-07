package flux

import "testing"

func TestBitmapSetGetCount(t *testing.T) {
	b := NewBitmap(10)
	if b.Count() != 0 || b.Complete() {
		t.Fatal("new bitmap should be empty and incomplete")
	}
	b.Set(0)
	b.Set(9)
	b.Set(9) // idempotent
	if !b.Get(0) || !b.Get(9) || b.Get(5) {
		t.Fatal("get mismatch")
	}
	if b.Count() != 2 {
		t.Errorf("count=%d want 2", b.Count())
	}
}

func TestBitmapComplete(t *testing.T) {
	b := NewBitmap(3)
	for i := uint64(0); i < 3; i++ {
		b.Set(i)
	}
	if !b.Complete() {
		t.Fatal("should be complete")
	}
}

func TestBitmapZeroLenComplete(t *testing.T) {
	b := NewBitmap(0)
	if !b.Complete() {
		t.Fatal("zero-length bitmap is vacuously complete")
	}
	if got := NeededChunks(b, 0); len(got) != 0 {
		t.Errorf("needed=%v want empty", got)
	}
}

func TestBitmapMarshalRoundTrip(t *testing.T) {
	b := NewBitmap(20)
	b.Set(1)
	b.Set(7)
	b.Set(19)
	data, err := b.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	var got Bitmap
	if err := got.UnmarshalBinary(data); err != nil {
		t.Fatal(err)
	}
	if got.Count() != 3 || !got.Get(1) || !got.Get(7) || !got.Get(19) {
		t.Fatal("round-trip lost bits")
	}
}

func TestNeededChunks(t *testing.T) {
	b := NewBitmap(5)
	b.Set(1)
	b.Set(3)
	got := NeededChunks(b, 5)
	want := []uint64{0, 2, 4}
	if len(got) != len(want) {
		t.Fatalf("got %v want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v want %v", got, want)
		}
	}
}
