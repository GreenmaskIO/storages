// Copyright 2026 Greenmask
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package encrypted

import (
	"fmt"
	"strings"

	"filippo.io/age"
)

// Key is the age key a Storage encrypts to and decrypts with: a post-quantum
// hybrid key (AGE-SECRET-KEY-PQ-1...) or an X25519 one (AGE-SECRET-KEY-1...).
// The zero Key is not a key; get one from ParseKey.
type Key struct {
	identity  age.Identity
	recipient age.Recipient
	public    string
}

// Recipient returns the public key, age1pq1... or age1...; it is safe to log
// and to store, for example to check on start that the same key is supplied.
func (k Key) Recipient() string { return k.public }

// ParseKey parses one age secret key: the bare line, or a whole key file as
// age-keygen writes it, whose comment lines are skipped. Whitespace around the
// key is ignored. Anything but exactly one hybrid or X25519 key, such as a
// public key, two keys or an SSH key, is ErrInvalidKey. The error never quotes
// the input.
func ParseKey(s string) (Key, error) {
	identities, err := age.ParseIdentities(strings.NewReader(strings.TrimSpace(s)))
	if err != nil {
		return Key{}, fmt.Errorf("%w: %v", ErrInvalidKey, err)
	}
	if len(identities) != 1 {
		return Key{}, fmt.Errorf("%w: %d keys, need exactly one", ErrInvalidKey, len(identities))
	}
	switch identity := identities[0].(type) {
	case *age.HybridIdentity:
		recipient := identity.Recipient()
		return Key{identity: identity, recipient: recipient, public: recipient.String()}, nil
	case *age.X25519Identity:
		recipient := identity.Recipient()
		return Key{identity: identity, recipient: recipient, public: recipient.String()}, nil
	default:
		return Key{}, fmt.Errorf("%w: unsupported key type %T", ErrInvalidKey, identity)
	}
}
