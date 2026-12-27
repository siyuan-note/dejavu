package dejavu

import (
	"os"

	"github.com/siyuan-note/dejavu/entity"
)

type SyncSourcePreview struct {
	LocalID                                              string
	LocalFiles, UploadFiles, OverwriteFiles, RemoveFiles int
}

// PreviewSyncSource reads authenticated file metadata, and the remote ignore rule
// when needed. It does not apply files or advance the synchronization baseline.
func (repo *Repo) PreviewSyncSource(remote *entity.Index, context map[string]interface{}) (ret SyncSourcePreview, err error) {
	lock.Lock()
	defer lock.Unlock()
	local, err := repo.Latest()
	if err != nil {
		return ret, err
	}
	localFiles, err := repo.getFiles(local.Files)
	if err != nil {
		return ret, err
	}
	remoteFiles, _, err := repo.getSyncCloudFiles(remote, true, context)
	if err != nil {
		return ret, err
	}
	ret.LocalID, ret.LocalFiles = local.ID, len(localFiles)
	linked, err := repo.syncLinkedPaths(localFiles, remoteFiles)
	if err != nil {
		return ret, err
	}
	links := syncLinkView{paths: linked}
	localFiles, remoteFiles = links.unlinked(localFiles), links.unlinked(remoteFiles)
	remoteIDs := map[string]bool{}
	for _, f := range remoteFiles {
		remoteIDs[f.ID] = true
	}
	localPaths := map[string]bool{}
	for _, f := range localFiles {
		localPaths[f.Path] = true
		if !remoteIDs[f.ID] {
			ret.UploadFiles++
		}
	}
	upserts, removes := repo.diffUpsertRemove(remoteFiles, localFiles)
	removes = repo.retainSyncConfigs(removes, remoteFiles)
	ret.RemoveFiles = len(removes)
	if len(upserts) > 0 || len(removes) > 0 {
		matcher, matcherErr := repo.cloudAssetIgnoreMatcher(remoteFiles, context)
		if matcherErr != nil {
			return ret, matcherErr
		}
		upserts = repo.filterIgnoredUpserts(upserts, matcher)
		for _, f := range removes {
			if f.Path != repo.ignoreRulePath && matcher.MatchesPath(f.Path) {
				ret.RemoveFiles--
			}
		}
	}
	for _, f := range upserts {
		if localPaths[f.Path] {
			ret.OverwriteFiles++
		}
	}
	if err = repo.visitReincludedFiles(localFiles, &MergeResult{Upserts: upserts, Removes: removes}, context,
		func(*entity.File, os.FileInfo) error {
			ret.OverwriteFiles++
			return nil
		}); err != nil {
		return ret, err
	}
	return
}
