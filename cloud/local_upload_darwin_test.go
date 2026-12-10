package cloud

import (
	"os"
	"testing"

	"golang.org/x/sys/unix"
)

func TestLocalUploadOnExFAT(t *testing.T) {
	mount := os.Getenv("DEJAVU_EXFAT_TEST_DIR")
	if mount == "" {
		t.Skip("DEJAVU_EXFAT_TEST_DIR is not set")
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(mount, &fs); err != nil {
		t.Fatal(err)
	}
	if fs.Flags&unix.MNT_LOCAL == 0 || unix.ByteSliceToString(fs.Fstypename[:]) != "exfat" {
		t.Fatalf("%s is not a locally mounted exFAT volume", mount)
	}
	endpoint, err := os.MkdirTemp(mount, "dejavu-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(endpoint); err != nil {
			t.Error(err)
		}
	})
	testLocalUploadBytesDoesNotReplaceConcurrentUpload(t, endpoint)
}
