package deskstream

import "strconv"

// keyAllow is the allow-list of key names a viewer's key message may carry:
// X keysym names (the names KeyboardEvent.key maps to are listed in
// docs/desktop-stream.md) and their keysym values. Nothing else is pressed
// by name; text goes through the text message.
var keyAllow = func() map[string]uint32 {
	m := map[string]uint32{
		// Editing and navigation.
		"BackSpace": 0xff08, "Tab": 0xff09, "Return": 0xff0d, "Pause": 0xff13,
		"Scroll_Lock": 0xff14, "Escape": 0xff1b, "Home": 0xff50, "Left": 0xff51,
		"Up": 0xff52, "Right": 0xff53, "Down": 0xff54, "Page_Up": 0xff55,
		"Page_Down": 0xff56, "Prior": 0xff55, "Next": 0xff56, "End": 0xff57, "Print": 0xff61, "Insert": 0xff63,
		"Menu": 0xff67, "Num_Lock": 0xff7f, "Delete": 0xffff,
		// Modifiers.
		"Shift_L": 0xffe1, "Shift_R": 0xffe2, "Control_L": 0xffe3, "Control_R": 0xffe4,
		"Caps_Lock": 0xffe5, "Meta_L": 0xffe7, "Meta_R": 0xffe8, "Alt_L": 0xffe9,
		"Alt_R": 0xffea, "Super_L": 0xffeb, "Super_R": 0xffec,
		// Printable ASCII by keysym name.
		"space": 0x20, "exclam": 0x21, "quotedbl": 0x22, "numbersign": 0x23,
		"dollar": 0x24, "percent": 0x25, "ampersand": 0x26, "apostrophe": 0x27,
		"parenleft": 0x28, "parenright": 0x29, "asterisk": 0x2a, "plus": 0x2b,
		"comma": 0x2c, "minus": 0x2d, "period": 0x2e, "slash": 0x2f,
		"colon": 0x3a, "semicolon": 0x3b, "less": 0x3c, "equal": 0x3d,
		"greater": 0x3e, "question": 0x3f, "at": 0x40, "bracketleft": 0x5b,
		"backslash": 0x5c, "bracketright": 0x5d, "asciicircum": 0x5e,
		"underscore": 0x5f, "grave": 0x60, "braceleft": 0x7b, "bar": 0x7c,
		"braceright": 0x7d, "asciitilde": 0x7e,
	}
	for c := 'a'; c <= 'z'; c++ {
		m[string(c)] = uint32(c)
		m[string(c-'a'+'A')] = uint32(c - 'a' + 'A')
	}
	for c := '0'; c <= '9'; c++ {
		m[string(c)] = uint32(c)
	}
	for i := range 24 {
		m["F"+strconv.Itoa(i+1)] = 0xffbe + uint32(i) // F1 .. F24
	}
	return m
}()

// runeKeysym is the keysym of a printable character: Latin-1 characters are
// their own keysym, every other one 0x01000000 + its code point (the X
// Unicode keysyms).
func runeKeysym(r rune) uint32 {
	if r >= 0x20 && r <= 0x7e || r >= 0xa0 && r <= 0xff {
		return uint32(r)
	}
	return 0x01000000 | uint32(r)
}
