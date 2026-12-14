package env

import (
	"testing"

	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

func TestDatabaseURLStandardFormat(t *testing.T) {
	db := Database{
		Username: "gc_user",
		Password: "Sample123",
		Host:     "localhost",
		Port:     "5432",
		Database: "groundcontrol",
	}

	require.Equal(t, "postgres://gc_user:Sample123@localhost:5432/groundcontrol?sslmode=disable", db.URL())
}

func TestDatabaseURLDriverRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name     string
		username string
		password string
		database string
	}{
		{name: "plain credentials", username: "gc_user", password: "Sample123", database: "groundcontrol"},
		{name: "percent in password", username: "gc_user", password: "Sample%Done", database: "groundcontrol"},
		{name: "reserved character in username", username: "gc:user", password: "Sample123", database: "groundcontrol"},
		{name: "space in database name", username: "gc_user", password: "Sample123", database: "ground control"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := Database{
				Username: tc.username,
				Password: tc.password,
				Host:     "localhost",
				Port:     "5432",
				Database: tc.database,
			}

			parsed, err := pq.NewConfig(db.URL())
			require.NoError(t, err)
			require.Equal(t, db.Username, parsed.User)
			require.Equal(t, db.Password, parsed.Password)
			require.Equal(t, db.Host, parsed.Host)
			require.Equal(t, uint16(5432), parsed.Port)
			require.Equal(t, db.Database, parsed.Database)
			require.Equal(t, pq.SSLMode("disable"), parsed.SSLMode)
		})
	}
}
