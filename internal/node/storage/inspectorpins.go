package storage

import (
	"errors"
	"fmt"
	"os"
)

// InspectorPins are the image files one inspector opens, all read-only. The
// caller passes them to the jailer and closes them once the launch returned.
type InspectorPins struct {
	Base      *os.File // <base image>/root.qcow2, a standalone qcow2
	Kernel    *os.File // <boot image>/kernel
	Initramfs *os.File // <boot image>/InspectorArtifact
}

// Close closes every pinned descriptor exactly once. It is idempotent.
func (p *InspectorPins) Close() error {
	if p == nil {
		return nil
	}
	var errs []error
	for _, f := range []**os.File{&p.Base, &p.Kernel, &p.Initramfs} {
		if *f != nil {
			errs = append(errs, (*f).Close())
			*f = nil
		}
	}
	return errors.Join(errs...)
}

// PinInspector opens the files of an inspector over base, the verified image
// the snapshot was made on. boot is the verified image whose kernel and
// InspectorArtifact it runs: base itself, or another image when base is older
// than the artifact. Nothing is followed, created or changed.
func PinInspector(base, boot Image) (_ *InspectorPins, returnErr error) {
	if !boot.Inspector {
		return nil, fmt.Errorf("storage: image %s has no %s", boot.ID, InspectorArtifact)
	}
	pins := &InspectorPins{}
	defer func() {
		if returnErr != nil {
			pins.Close()
		}
	}()
	for _, f := range []struct {
		img  Image
		name string
		dst  **os.File
	}{{base, "root.qcow2", &pins.Base}, {boot, "kernel", &pins.Kernel}, {boot, InspectorArtifact, &pins.Initramfs}} {
		file, err := openImageFile(f.img, f.name)
		if err != nil {
			return nil, err
		}
		*f.dst = file
	}
	header, err := readQCOWHeader(pins.Base)
	if err != nil {
		return nil, fmt.Errorf("storage: image %s: base: %w", base.ID, err)
	}
	if header.backing != "" {
		return nil, fmt.Errorf("storage: image %s: base is not standalone (backing %q)", base.ID, header.backing)
	}
	return pins, nil
}

// openImageFile opens one regular file of a verified image read-only.
func openImageFile(img Image, name string) (*os.File, error) {
	root, err := os.OpenRoot(img.Dir)
	if err != nil {
		return nil, fmt.Errorf("storage: open image %s: %w", img.ID, err)
	}
	defer root.Close()
	f, err := openChecked(root, name, os.O_RDONLY, false)
	if err != nil {
		return nil, fmt.Errorf("storage: image %s: open %s: %w", img.ID, name, err)
	}
	return f, nil
}
