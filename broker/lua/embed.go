// Package lua embeds the same atomic Redis operations used by broker/delivery.py.
package lua

import _ "embed"

//go:embed clock.lua
var clock string

//go:embed claim.lua
var claim string

//go:embed transition.lua
var transition string

var Claim = clock + claim
var Transition = clock + transition
