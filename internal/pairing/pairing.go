// Package pairing makes and checks the short code that a browser host must
// present before the bridge accepts it.
package pairing

import (
	"crypto/rand"
	"math/big"
	"strings"
)

const (
	// alphabet leaves out the look-alikes 0, 1, I, L and O.
	alphabet   = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"
	codeLength = 6
)

// NewCode returns a random pairing code from crypto/rand. rand.Int samples
// uniformly, so there is no modulo bias.
func NewCode() string {
	max := big.NewInt(int64(len(alphabet)))
	var b strings.Builder
	for i := 0; i < codeLength; i++ {
		n, err := rand.Int(rand.Reader, max)
		if err != nil {
			// crypto/rand does not fail on supported platforms; a code
			// from a broken source would be unsafe to use.
			panic("pairing: crypto/rand failed: " + err.Error())
		}
		b.WriteByte(alphabet[n.Int64()])
	}
	return b.String()
}

// Valid reports whether code has the right length and only alphabet characters.
func Valid(code string) bool {
	if len(code) != codeLength {
		return false
	}
	for i := 0; i < len(code); i++ {
		if strings.IndexByte(alphabet, code[i]) < 0 {
			return false
		}
	}
	return true
}
