package dejavu

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/logging"
)

func TestSyncDiffLogSamplesPreserveAllChanges(t *testing.T) {
	name := filepath.Join(t.TempDir(), "sync.log")
	previous := logging.LogPath
	logging.SetLogPath(name)
	t.Cleanup(func() { logging.SetLogPath(previous) })

	var local, cloud []*entity.File
	for i := range 100 {
		p := fmt.Sprintf("/assets/%d.txt", i)
		local = append(local, entity.NewFile(p, 1, 1000))
		cloud = append(cloud, entity.NewFile(p, 1, 2000))
	}
	changes, removed := (&Repo{}).diffUpsertRemove(cloud, local, true)
	if len(changes) != len(cloud) || len(removed) != 0 {
		t.Fatalf("unexpected difference: %d upserts, %d removes", len(changes), len(removed))
	}
	logSyncFiles("cloud upsert", changes)
	logSyncFiles("cloud remove", removed)
	data, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	log := string(data)
	if strings.Count(log, "lUpdated=") != syncLogSampleSize || strings.Count(log, "cloud upsert [total=100]") != 1 ||
		strings.Count(log, "/assets/") != 3*syncLogSampleSize || strings.Contains(log, "cloud remove") {
		t.Fatalf("unexpected sync diagnostics: %s", log)
	}
}
