package cli

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"
)

const (
	// attachmentsDir is where `prompt --attach` puts files, relative to the
	// sandbox user's home (the push destination).
	attachmentsDir = "attachments"
	// maxAttachments bounds one prompt; a mistake such as a glob over a
	// directory should not upload thousands of files.
	maxAttachments = 20
	// maxAttachmentBaseBytes bounds the cleaned base name kept in a file name.
	maxAttachmentBaseBytes = 80
)

// attachmentGuestDir is the absolute directory the attachments land in.
var attachmentGuestDir = path.Join(pushGuestHome, attachmentsDir)

// attachment is one local file to upload and the name it gets on the sandbox.
type attachment struct {
	local string
	name  string
}

// guestPath is where the file is on the sandbox.
func (t attachment) guestPath() string { return path.Join(attachmentGuestDir, t.name) }

// cleanAttachmentBase turns the base name of a local file into one safe to put
// in a file name on the sandbox: only letters, digits, dot, dash and
// underscore, no leading dot (no hidden file), at most maxAttachmentBaseBytes.
func cleanAttachmentBase(local string) string {
	// Both separators, so a Windows path is cut right on any system.
	base := local[strings.LastIndexAny(local, `/\`)+1:]
	var b strings.Builder
	for _, r := range base {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_', r == '.':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	cleaned := strings.TrimLeft(b.String(), ".")
	if len(cleaned) > maxAttachmentBaseBytes {
		// Keep the extension: it tells the agent what the file is.
		ext := path.Ext(cleaned)
		if len(ext) > 16 {
			ext = ""
		}
		cleaned = cleaned[:maxAttachmentBaseBytes-len(ext)] + ext
	}
	if cleaned == "" {
		return "file"
	}
	return cleaned
}

// planAttachments checks that every path is a readable regular file (a symbolic
// link to one is followed: the user named it) and gives each a name that cannot
// collide with another or with an earlier upload, or escape the attachments
// directory: <UTC time>-<random>-<cleaned base name>.
func planAttachments(paths []string, now time.Time) ([]attachment, error) {
	if len(paths) > maxAttachments {
		return nil, &UsageError{Err: fmt.Errorf("--attach takes at most %d files", maxAttachments)}
	}
	stamp := now.UTC().Format("20060102T150405")
	plan := make([]attachment, 0, len(paths))
	for _, local := range paths {
		if strings.TrimSpace(local) == "" || strings.ContainsRune(local, '\x00') {
			return nil, &UsageError{Err: errors.New("--attach needs a file path")}
		}
		base := cleanAttachmentBase(local)
		info, err := os.Stat(local)
		if err == nil {
			// A link would be archived as a link: name the file it points at.
			if resolved, linkErr := filepath.EvalSymlinks(local); linkErr == nil {
				local = resolved
			}
		}
		if err != nil {
			return nil, &UsageError{Err: fmt.Errorf("--attach: %s is not readable", base)}
		}
		if !info.Mode().IsRegular() {
			return nil, &UsageError{Err: fmt.Errorf("--attach: %s is not a regular file", base)}
		}
		var random [4]byte
		if _, err := rand.Read(random[:]); err != nil {
			return nil, errors.New("cannot choose an attachment name")
		}
		plan = append(plan, attachment{
			local: local,
			name:  stamp + "-" + hex.EncodeToString(random[:]) + "-" + base,
		})
	}
	return plan, nil
}

// stageAttachments puts the planned files, under their new names, into dir (a
// private temporary directory). A hard link is used when the file system
// allows it, a copy otherwise.
func stageAttachments(dir string, plan []attachment) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	for _, t := range plan {
		if err := os.Link(t.local, filepath.Join(dir, t.name)); err == nil {
			continue
		}
		src, err := os.Open(t.local)
		if err != nil {
			return fmt.Errorf("--attach: %s is not readable", cleanAttachmentBase(t.local))
		}
		dst, err := root.OpenFile(t.name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			src.Close()
			return err
		}
		_, copyErr := io.Copy(dst, src)
		src.Close()
		if closeErr := dst.Close(); copyErr == nil {
			copyErr = closeErr
		}
		if copyErr != nil {
			return fmt.Errorf("--attach: copy %s failed", cleanAttachmentBase(t.local))
		}
	}
	return nil
}

// uploadAttachments sends the planned files to the sandbox's attachments
// directory through the push path: one tar, extracted as the sandbox user. The
// push path has no size limit of its own beyond the server's upload limit.
func (a *App) uploadAttachments(ctx context.Context, client APIClient, sandbox string, plan []attachment) error {
	staging, err := os.MkdirTemp("", "bbraft-attach-")
	if err != nil {
		return errors.New("--attach: cannot create a staging directory")
	}
	defer os.RemoveAll(staging)
	if err := stageAttachments(staging, plan); err != nil {
		return err
	}
	_, err = PushDirectory(ctx, client, NewUploadClient(a.opts.HTTPClient), PushRequest{
		SandboxID:   sandbox,
		Source:      staging,
		Destination: attachmentsDir,
	}, PushOutput{Progress: io.Discard})
	if err != nil {
		return fmt.Errorf("--attach: upload failed: %w", err)
	}
	return nil
}

// promptWithAttachments appends the uploaded paths to the prompt text, in a
// short block the agent can read.
func promptWithAttachments(text string, plan []attachment) string {
	if len(plan) == 0 {
		return text
	}
	var b strings.Builder
	b.WriteString(text)
	b.WriteString("\n\nAttached files (on this sandbox):\n")
	for _, t := range plan {
		b.WriteString("- " + t.guestPath() + "\n")
	}
	return strings.TrimRight(b.String(), "\n")
}
