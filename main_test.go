package main

import "testing"

func TestGreeting(t *testing.T) {
	cases := []struct{ in, want string }{
		{"", "hello, world"},
		{"rahul", "hello, rahul"},
	}
	for _, c := range cases {
		if got := greeting(c.in); got != c.want {
			t.Errorf("greeting(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}
