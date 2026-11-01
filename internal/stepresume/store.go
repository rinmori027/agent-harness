package stepresume

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

func digest(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	} // Records contain only concrete JSON data.
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func readRecord[T any](path string, v *T) (err error) {
	defer func() {
		if err != nil {
			err = fmt.Errorf("read step record %s: %w", path, err)
		}
	}()
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	actual, err := os.Lstat(path)
	if err != nil || !actual.Mode().IsRegular() || !info.Mode().IsRegular() || !os.SameFile(info, actual) || info.Size() > 256<<20 {
		return errors.New("unsafe or oversized step record")
	}
	b, err := io.ReadAll(io.LimitReader(f, (256<<20)+1))
	if err != nil {
		return err
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	// Decode into a fresh value: omitted fields from an earlier schema must not
	// retain values from another generation passed in by the caller.
	var decoded T
	if err = d.Decode(&decoded); err != nil {
		return err
	}
	if d.Decode(new(any)) != io.EOF {
		return errors.New("trailing step record data")
	}
	canonical, err := json.MarshalIndent(decoded, "", "  ")
	if err != nil {
		return err
	}
	if !bytes.Equal(b, append(canonical, '\n')) {
		return errors.New("noncanonical step record")
	}
	*v = decoded
	return nil
}

func syncDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

func mkdir(path string) error {
	if err := os.Mkdir(path, 0700); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

// publish commits only complete, synced JSON. If directory sync fails after the
// rename, the caller must stop: the file may already be visible on disk.
func publish(path string, v any, replace bool, observe func(string)) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	if len(b) > 256<<20 {
		return errors.New("step record exceeds 256 MiB")
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".step-pending-")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if err = f.Chmod(0600); err != nil {
		return errors.Join(err, f.Close())
	}
	b = append(b, '\n')
	// The host can observe a genuinely incomplete temporary record for process
	// fault injection. Neither chunk is authoritative until publication + head.
	cut := len(b) / 2
	if _, err = f.Write(b[:cut]); err != nil {
		return errors.Join(err, f.Close())
	}
	if observe != nil {
		observe("partial")
	}
	if _, err = f.Write(b[cut:]); err != nil {
		return errors.Join(err, f.Close())
	}
	if err = errors.Join(f.Sync(), f.Close()); err != nil {
		return err
	}
	if observe != nil {
		observe("staged")
	}
	if replace {
		err = os.Rename(name, path)
	} else {
		// Link publishes without overwriting a previous immutable record. Both
		// names are on the same trusted local filesystem; sync follows unlink.
		err = os.Link(name, path)
		if err == nil {
			err = os.Remove(name)
		}
	}
	if err != nil {
		return fmt.Errorf("publish %s: %w", filepath.Base(path), err)
	}
	if observe != nil {
		observe("published")
	}
	if err = syncDir(filepath.Dir(path)); err != nil {
		return err
	}
	if observe != nil {
		observe("durable")
	}
	return nil
}
