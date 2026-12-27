package dejavu

import (
	"fmt"
	"os"
	"path"
	"strings"

	"github.com/siyuan-note/dejavu/cloud"
)

// Options 显式指定仓库路径、设备信息和应用层忽略策略。
type Options struct {
	DataPath, RepoPath, HistoryPath, TempPath string
	DeviceID, DeviceName, DeviceOS            string
	AESKey                                    []byte
	IgnoreLines                               []string
	IgnoreRulePath                            string
	Cloud                                     cloud.Cloud
	// HiddenDirectoryNames 显式保留应用允许遍历的点前缀目录名称。
	HiddenDirectoryNames []string
	// SyncDirectoryFromConfig 从配置文件路径识别必须与内容一起合并的顶层目录，其他路径返回空字符串。
	SyncDirectoryFromConfig func(path string) string
	// SyncConfigForDocument 返回正文及其附件所属的完整配置路径，其他文件返回空字符串。与 SyncDirectoryFromConfig 配合使用。
	SyncConfigForDocument func(path string) string
	// AllowCrossDirectoryMove 核对配置是否允许文档跨顶层目录移动。两端都允许时才归并跨目录的文档位置。
	AllowCrossDirectoryMove func(config []byte) bool
	// SyncDirectoryMetadata 识别文档关联的数据。文档或整目录归档时，同时保存本轮将被替换或删除的本机版本。
	SyncDirectoryMetadata func(path string) bool
	// OnSyncDirectoryRemoved 在整目录同步历史写入且配置删除后通知应用，可将未参与同步的本地文件与该历史一起保留。
	// 两个参数分别是工作区和本次历史中的目录绝对路径。回调不得重入仓库操作。
	OnSyncDirectoryRemoved func(dataDir, historyDir string)
	// PathFilter 返回是否忽略当前条目，目录剪枝通过 filepath.SkipDir 表示。
	PathFilter func(os.FileInfo, string) (bool, error)
	// OnCloudIndexList 接收 refs/ 列举及 S3 面板清单读取结果，nil 表示成功（含空列表），不改变同步的回退行为。
	// 回调可能并发执行，且可能晚于获取最新索引返回；实现不得重入仓库操作。
	OnCloudIndexList func(error)
	// RepairWidgetPathsOnDownload 兼容云端快照中带反斜杠的挂件文件路径，包括插件的 widget 子目录。
	RepairWidgetPathsOnDownload bool
	// PreferCanonicalPathsOnDownload 在同一云端快照的反斜杠别名对应已有正斜杠路径时保留正斜杠版本并备份别名。
	PreferCanonicalPathsOnDownload bool
}

// NewRepoWithOptions 创建使用显式应用策略的仓库，NewRepo 保留旧调用方的忽略行为。
func NewRepoWithOptions(options Options) (*Repo, error) {
	rulePath := options.IgnoreRulePath
	if rulePath != "" && (strings.ContainsAny(rulePath, "\\:\x00") || strings.HasPrefix(rulePath, "/") ||
		path.Clean(rulePath) != rulePath || rulePath == "." || rulePath == ".." || strings.HasPrefix(rulePath, "../")) {
		return nil, fmt.Errorf("invalid relative ignore rule path: %q", rulePath)
	}
	repo, err := NewRepo(options.DataPath, options.RepoPath, options.HistoryPath, options.TempPath,
		options.DeviceID, options.DeviceName, options.DeviceOS, options.AESKey, options.IgnoreLines, options.Cloud)
	if err != nil {
		return nil, err
	}
	repo.onCloudIndexList = options.OnCloudIndexList
	repo.syncDirectoryFromConfig = options.SyncDirectoryFromConfig
	repo.syncConfigForDocument = options.SyncConfigForDocument
	repo.allowCrossDirectoryMove = options.AllowCrossDirectoryMove
	repo.syncDirectoryMetadata = options.SyncDirectoryMetadata
	repo.onSyncDirectoryRemoved = options.OnSyncDirectoryRemoved
	repo.repairWidgetPathsOnDownload = options.RepairWidgetPathsOnDownload
	repo.preferCanonicalPathsOnDownload = options.PreferCanonicalPathsOnDownload
	repo.ignoreRulePath = ""
	if rulePath != "" {
		repo.ignoreRulePath = "/" + rulePath
	}
	repo.pathFilter = func(info os.FileInfo, absPath string) (bool, error) {
		// 内置过滤只用相对路径判断隐藏目录是否包含规则文件。普通文件通过过滤后再由扫描阶段计算路径。
		var rel string
		if info != nil && info.IsDir() {
			rel = repo.relPath(absPath)
		}
		if ignored, err := IgnorePath(info, absPath, rel, rulePath, options.HiddenDirectoryNames...); ignored || err != nil {
			return ignored, err
		}
		if options.PathFilter != nil {
			if ignored, err := options.PathFilter(info, absPath); ignored || err != nil {
				return ignored, err
			}
		}
		return info.IsDir(), nil
	}
	return repo, nil
}
