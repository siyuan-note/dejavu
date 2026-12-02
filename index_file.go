package dejavu

import (
	"errors"
	"fmt"
	"os"

	"github.com/siyuan-note/dejavu/entity"
)

func (repo *Repo) putIndexedFile(file *entity.File, stamp fileStamp) error {
	abs := repo.absPath(file.Path)
	info, err := os.Stat(abs)
	if err != nil {
		return err
	}
	if actual := stampFile(abs, info); actual != stamp {
		return indexFileStampChanged(file.Path, stamp, actual)
	}
	file.ID = file.ContentID()
	if _, err = repo.store.Stat(file.ID); errors.Is(err, os.ErrNotExist) {
		return repo.store.PutFile(file)
	} else if err != nil {
		return err
	}
	previous, err := repo.store.GetFile(file.ID)
	if err != nil {
		return err
	}
	if previous.ID != file.ID || previous.ContentID() != file.ID {
		return fmt.Errorf("%w: inconsistent indexed file: %s", ErrRepoFatal, file.Path)
	}
	return nil
}
