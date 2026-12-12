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
	"strings"
	"testing"

	"filippo.io/age"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseKey(t *testing.T) {
	hybrid, err := age.GenerateHybridIdentity()
	require.NoError(t, err)
	hybridKey := hybrid.String()
	hybridPublic := hybrid.Recipient().String()
	x25519, err := age.ParseX25519Identity(x25519Key)
	require.NoError(t, err)
	x25519Public := x25519.Recipient().String()
	tests := []struct {
		name          string
		in            string
		wantRecipient string
	}{
		{name: "a hybrid key", in: hybridKey, wantRecipient: hybridPublic},
		{name: "an X25519 key", in: x25519Key, wantRecipient: x25519Public},
		{
			name:          "an age-keygen key file",
			in:            "# created: 2026-12-12T13:19:00+02:00\n# public key: " + hybridPublic + "\n" + hybridKey + "\n",
			wantRecipient: hybridPublic,
		},
		{name: "whitespace around the key", in: "  " + x25519Key + " \r\n", wantRecipient: x25519Public},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Act
			key, err := ParseKey(tt.in)

			// Assert
			require.NoError(t, err)
			assert.Equal(t, tt.wantRecipient, key.Recipient())
		})
	}
}

func TestParseKey_invalid(t *testing.T) {
	hybrid, err := age.GenerateHybridIdentity()
	require.NoError(t, err)
	tests := []struct {
		name string
		in   string
	}{
		{name: "empty", in: ""},
		{name: "comments only", in: "# created: 2026-12-12T13:19:00+02:00\n"},
		{name: "a public key", in: hybrid.Recipient().String()},
		{name: "two keys", in: x25519Key + "\n" + otherX25519Key},
		{name: "a truncated key", in: x25519Key[:len(x25519Key)-1]},
		{name: "a lowercase key", in: strings.ToLower(x25519Key)},
		{name: "an SSH key", in: "-----BEGIN OPENSSH PRIVATE KEY-----"},
		{name: "a plugin key", in: "AGE-PLUGIN-YUBIKEY-1QYQSZQGPQYQSZQGPQYQSZQGPQYQSZQGPQYQSZQGPQYQSZQGPQYQSZQGPQYQS"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Act
			_, err := ParseKey(tt.in)

			// Assert
			require.ErrorIs(t, err, ErrInvalidKey)
			if tt.in != "" {
				assert.NotContains(t, err.Error(), tt.in)
			}
		})
	}
}
