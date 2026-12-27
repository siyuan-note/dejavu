// DejaVu - Data snapshot and sync.
// Copyright (c) 2022-present, b3log.org
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package entity

import (
	"bytes"
	"strconv"

	"github.com/siyuan-note/dejavu/util"
)

// File 描述了文件。
type File struct {
	ID      string   `json:"id"`      // Hash
	Path    string   `json:"path"`    // 文件路径
	Size    int64    `json:"size"`    // 文件大小
	Updated int64    `json:"updated"` // 最后更新时间
	Chunks  []string `json:"chunks"`  // 文件分块列表
}

func NewFile(path string, size int64, updated int64) (ret *File) {
	ret = &File{
		Path:    path,
		Size:    size,
		Updated: updated,
	}
	buf := bytes.Buffer{}
	buf.WriteString(ret.Path)
	buf.WriteString(strconv.FormatInt(ret.Updated/1000, 10))
	ret.ID = util.Hash(buf.Bytes())
	return
}

// ContentID 将新文件记录绑定到路径、毫秒时间、大小和有序分块；历史记录继续使用索引保存的 ID。
func (f *File) ContentID() string {
	// 校验完整索引时每个文件都会编码一次。常见的单分块文档可以直接在栈上完成编码。
	var storage [192]byte
	buf := append(storage[:0], "file-v2\x00"...)
	buf = append(buf, f.Path...)
	buf = append(buf, 0)
	buf = strconv.AppendInt(buf, f.Updated, 10)
	buf = append(buf, 0)
	buf = strconv.AppendInt(buf, f.Size, 10)
	for _, chunk := range f.Chunks {
		buf = append(buf, 0)
		buf = append(buf, chunk...)
	}
	return util.Hash(buf)
}

func (f *File) SecUpdated() int64 {
	return f.Updated / 1000
}
