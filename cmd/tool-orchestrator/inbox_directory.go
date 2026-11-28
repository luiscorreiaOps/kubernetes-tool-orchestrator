package main

import (
	"errors"
	"fmt"
	"os"
)

// This command has a fixed mount point and never consumes model arguments,
// configuration, credentials, or an invocation journal.
var prepareInbox = initializeInbox
var inboxDirectorySync = syncInboxParent

// createInboxDirectory is replaceable in tests: permission-based failures cannot
// be provoked when tests run as root.
var createInboxDirectory = func(root *os.Root) error { return root.Mkdir("inbox", 0700) }

func initializeInbox(parent string) error {
	root, err := os.OpenRoot(parent)
	if err != nil {
		return fmt.Errorf("inbox volume unavailable")
	}
	defer func() { _ = root.Close() }()
	if err = createInboxDirectory(root); err != nil && !errors.Is(err, os.ErrExist) {
		return fmt.Errorf("private inbox directory creation failed")
	}
	info, err := root.Lstat("inbox")
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return fmt.Errorf("existing inbox must be a private directory")
	}
	if inboxDirectorySync(root) != nil {
		return fmt.Errorf("inbox volume synchronization failed")
	}
	return nil
}

func syncInboxParent(root *os.Root) error {
	directory, err := root.Open(".")
	if err != nil {
		return err
	}
	defer func() { _ = directory.Close() }()
	return directory.Sync()
}
