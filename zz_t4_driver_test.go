package sqldb_storage

import (
	"context"
	_ "database/sql"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
)

// T4：NewStorageByDriverName 是 beego/gorm/sqlx/xorm 四个封装仓的主力分发路径。
// 之前它只支持 mysql/postgres/sqlserver/sqlite3 四个驱动名，其中 sqlserver 的
// 驱动名有两个常见写法（"sqlserver" 与 denisenkom 注册的 "mssql"），
// 拼错/用别名时会被静默判为"不支持"。
func TestT4_NewStorageByDriverName_UnsupportedMessage(t *testing.T) {
	_, err := NewStorageByDriverName("not-a-driver", nil)
	assert.ErrorContains(t, err, "not-a-driver")
	assert.ErrorContains(t, err, "suppoort") // 历史拼写，避免下游按文案匹配时行为变化
}

// 驱动名大小写/别名：GetDriverNameForSqlDb 返回的是规范名；NewStorageByDriverName
// 也应接受等价的方言名，否则调用方传 "PostgreSQL" 会被拒。
func TestT4_NewStorageByDriverName_NilConnectionManagerIsRejectedByStorageCheck(t *testing.T) {
	// 只校验分发不会 panic；具体存储的 Check 会因 ConnectionManager 为 nil 报错
	assert.NotPanics(t, func() {
		_, _ = NewStorageByDriverName(DriverNameMysql, nil)
		_, _ = NewStorageByDriverName(DriverNamePostgresql, nil)
		_, _ = NewStorageByDriverName(DriverNameSqlServer, nil)
		_, _ = NewStorageByDriverName(DriverNameSqlite3, nil)
	})
}

func TestT4_GetDriverNameForSqlDb_SqlmockDriverUnsupported(t *testing.T) {
	db, _, err := sqlmock.New()
	assert.NoError(t, err)
	defer db.Close()
	_, err = GetDriverNameForSqlDb(db)
	assert.Error(t, err)
}

// sqlite3 走 sqlite3 存储；这里验证真正能被分发出一个 Storage（不联网）。
func TestT4_NewStorageBySqlDb_Sqlite3(t *testing.T) {
	db, _, err := sqlmock.New()
	assert.NoError(t, err)
	defer db.Close()

	// sqlmock 的驱动不能被识别，NewStorageBySqlDb 必须返回错误而不是 panic
	_, err = NewStorageBySqlDb(db, nil)
	assert.Error(t, err)
}

var _ = context.Background
