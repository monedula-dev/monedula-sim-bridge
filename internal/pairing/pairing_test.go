package pairing

import (
	"strings"
	"testing"
)

func TestNewCodeShape(t *testing.T) {
	for i := 0; i < 1000; i++ {
		c := NewCode()
		if len(c) != 6 {
			t.Fatalf("code %q has length %d, want 6", c, len(c))
		}
		for _, r := range c {
			if !strings.ContainsRune(alphabet, r) {
				t.Fatalf("code %q has %q outside the alphabet", c, r)
			}
		}
		if !Valid(c) {
			t.Fatalf("NewCode returned %q, which Valid rejects", c)
		}
	}
}

func TestNewCodeVaries(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 1000; i++ {
		seen[NewCode()] = true
	}
	if len(seen) < 2 {
		t.Fatal("1000 codes were all equal")
	}
}

func TestValid(t *testing.T) {
	cases := map[string]bool{
		"ABCDEF":  true,
		"234567":  true,
		"HJKMNP":  true,
		"":        false,
		"ABCDE":   false,
		"ABCDEFG": false,
		"ABCDE0":  false, // 0 not in alphabet
		"ABCDEI":  false, // I not in alphabet
		"ABCDEO":  false, // O not in alphabet
		"ABCDEL":  false, // L not in alphabet
		"abcdef":  false,
		"ABCDE!":  false,
		"ABCDÉF":  false,
	}
	for code, want := range cases {
		if got := Valid(code); got != want {
			t.Errorf("Valid(%q) = %v, want %v", code, got, want)
		}
	}
}
