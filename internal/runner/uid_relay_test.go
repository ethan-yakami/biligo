package runner

import "testing"

func TestExtractDedeUserID(t *testing.T) {
	if got := extractDedeUserID("SESSDATA=abc; DedeUserID=523875852; bili_jct=xyz"); got != "523875852" {
		t.Fatalf("got %q, want 523875852", got)
	}
	if got := extractDedeUserID(`{"DedeUserID":"12345"}`); got != "12345" {
		t.Fatalf("got %q, want 12345", got)
	}
	if got := extractDedeUserID("SESSDATA=abc"); got != "" {
		t.Fatalf("got %q, want empty", got)
	}
}

func TestAcquireRestockUIDLease(t *testing.T) {
	cookieA := "SESSDATA=a; DedeUserID=999000111"
	cookieB := "SESSDATA=b; DedeUserID=999000222"

	ok1, rel1 := acquireRestockUIDLease(cookieA)
	if !ok1 {
		t.Fatal("first acquire for UID A should succeed")
	}
	defer rel1()

	ok2, rel2 := acquireRestockUIDLease(cookieA)
	if ok2 {
		rel2()
		t.Fatal("second concurrent acquire for same UID A should be rejected")
	}

	okB, relB := acquireRestockUIDLease(cookieB)
	if !okB {
		t.Fatal("different UID B should acquire concurrently without blocking")
	}
	relB()

	rel1()
	ok3, rel3 := acquireRestockUIDLease(cookieA)
	if !ok3 {
		t.Fatal("acquire after release should succeed")
	}
	rel3()
}
