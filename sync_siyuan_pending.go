package dejavu

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"github.com/88250/gulu"
	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
	"github.com/siyuan-note/logging"
)

type siyuanPendingPublication struct {
	Scope      string `json:"scope"`
	BaseRef    string `json:"baseRef"`
	Sequence   int    `json:"sequence"`
	SequenceID string `json:"sequenceID"`
	Published  string `json:"published"`
	Local      string `json:"local"`
}

const pendingSiYuanPublicationFile = "sync-siyuan-publication.json"

func (repo *Repo) siyuanPublicationScope() string {
	backend, ok := repo.cloud.(*cloud.SiYuan)
	if !ok {
		return ""
	}
	return util.Hash([]byte(backend.Conf.Server + "\x00" + backend.Conf.Endpoint + "\x00" +
		backend.Conf.UserID + "\x00" + backend.Conf.Dir + "\x00" + repo.DeviceID))
}

func readSiYuanPublication(repoPath string) (*siyuanPendingPublication, error) {
	data, err := os.ReadFile(filepath.Join(repoPath, pendingSiYuanPublicationFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var pending siyuanPendingPublication
	if err = json.Unmarshal(data, &pending); err != nil {
		return nil, err
	}
	if !util.IsValidID(pending.Scope) || !util.IsValidID(pending.Published) || !util.IsValidID(pending.Local) ||
		!util.IsValidID(pending.BaseRef) || pending.BaseRef == pending.Published || pending.Sequence < 0 ||
		(pending.SequenceID != "" && !util.IsValidID(pending.SequenceID)) {
		return nil, errors.New("invalid pending SiYuan sync publication")
	}
	return &pending, nil
}

func (repo *Repo) readPendingSiYuanPublication() (*siyuanPendingPublication, error) {
	scope := repo.siyuanPublicationScope()
	if scope == "" {
		return nil, nil
	}
	pending, err := readSiYuanPublication(repo.Path)
	if err != nil || pending == nil || pending.Scope != scope {
		return nil, err
	}
	return pending, nil
}

func (repo *Repo) savePendingSiYuanPublication(base cloudSyncBase, published, local string) error {
	pending := siyuanPendingPublication{Scope: repo.siyuanPublicationScope(), BaseRef: base.ref.id,
		Sequence: base.sequence.number, SequenceID: base.sequence.id, Published: published, Local: local}
	data, err := json.Marshal(pending)
	if err != nil {
		return err
	}
	return gulu.File.WriteFileSafer(filepath.Join(repo.Path, pendingSiYuanPublicationFile), data, 0600)
}

// reconcilePendingSiYuanPublication 用已确认的本机发布恢复合并基点，避免将该版本当成另一台设备的编辑。
func (repo *Repo) reconcilePendingSiYuanPublication(base *cloudSyncBase, cloudLatestID string, context map[string]interface{}) (bool, error) {
	pending, err := repo.readPendingSiYuanPublication()
	if err != nil || pending == nil {
		return false, err
	}
	if (base.ref.id == pending.BaseRef || !base.ref.exists) &&
		(base.sequence.number <= pending.Sequence || base.sequence.id == pending.SequenceID) {
		return false, ErrSiYuanSyncPublishPending
	}
	confirmed := base.ref.exists && base.ref.id == pending.Published && cloudLatestID == pending.Published
	if confirmed {
		if base.sequence.id != pending.Published && (base.sequence.number != pending.Sequence || base.sequence.id != pending.SequenceID) {
			return false, ErrCloudSyncChanged
		}
		if err = repo.checkCloudSyncBase(*base, context, "confirm-previous-publish"); err != nil {
			return false, err
		}
		index, err := repo.store.GetIndex(pending.Local)
		if err != nil {
			return false, err
		}
		if err = repo.updateLatestSyncSource(index); err != nil {
			return false, err
		}
		// 主引用已确认，历史和序号仍可能未发布。先保存重试点，再移除待确认记录。
		if err = repo.savePendingHistory(pending.Published); err != nil {
			return false, err
		}
		if base.sequence.id != pending.Published {
			if err = repo.publishSyncSequence(&base.sequence, pending.Published); err != nil {
				return false, err
			}
		}
		logging.LogInfof("confirmed previous SiYuan sync publication [id=%s]", pending.Published)
	}
	err = os.Remove(filepath.Join(repo.Path, pendingSiYuanPublicationFile))
	if errors.Is(err, os.ErrNotExist) {
		err = nil
	}
	return confirmed, err
}

func (repo *Repo) recoverCloudPublication(base *cloudSyncBase, latest *entity.Index, traffic *TrafficStat, history string, context map[string]interface{}) (bool, error) {
	confirmed, err := repo.reconcilePendingSiYuanPublication(base, latest.ID, context)
	if err != nil {
		return false, err
	}
	if confirmed {
		history = latest.ID
	}
	if history == "" {
		return false, nil
	}
	// 云端已前进时不能把旧版本重新插到历史首位。
	recovering := history == latest.ID && base.ref.exists && base.ref.id == history
	if recovering {
		if err = repo.checkCloudSyncBase(*base, context, "before-history-retry"); err != nil {
			return false, err
		}
		if err = repo.updateCloudIndexesV2(latest, traffic, context); err != nil {
			return false, err
		}
	}
	if err = os.Remove(repo.pendingHistoryPath()); err != nil && !os.IsNotExist(err) {
		return false, err
	}
	return recovering, nil
}
