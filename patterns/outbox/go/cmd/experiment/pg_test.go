package main

import "testing"

func TestWithSearchPath(t *testing.T) {
	tests := []struct{ dsn, want string }{
		{
			"postgres://orders:orders@localhost:5432/orders?sslmode=disable",
			"postgres://orders:orders@localhost:5432/orders?search_path=exp_ab12&sslmode=disable",
		},
		{
			"postgresql://orders:orders@localhost/orders",
			"postgresql://orders:orders@localhost/orders?search_path=exp_ab12",
		},
		{
			"host=localhost user=orders dbname=orders ",
			"host=localhost user=orders dbname=orders search_path=exp_ab12",
		},
	}
	for _, tt := range tests {
		got, err := withSearchPath(tt.dsn, "exp_ab12")
		if err != nil {
			t.Errorf("withSearchPath(%q) returned error: %v", tt.dsn, err)
			continue
		}
		if got != tt.want {
			t.Errorf("withSearchPath(%q) = %q, want %q", tt.dsn, got, tt.want)
		}
	}
}
