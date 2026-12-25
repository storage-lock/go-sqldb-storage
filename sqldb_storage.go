package sqldb_storage

import (
	"context"
	"database/sql"
	"fmt"
	mssql "github.com/denisenkom/go-mssqldb"
	"github.com/go-sql-driver/mysql"
	"github.com/lib/pq"
	_ "github.com/lib/pq"
	"github.com/mattn/go-sqlite3"
	mysql_storage "github.com/storage-lock/go-mysql-storage"
	postgresql_storage "github.com/storage-lock/go-postgresql-storage"
	sqlite3_storage "github.com/storage-lock/go-sqlite3-storage"
	sqlserver_storage "github.com/storage-lock/go-sqlserver-storage"
	"github.com/storage-lock/go-storage"
	"reflect"
)

// TODO 2023-8-6 23:09:42 扩展更多支持的驱动
const (
	DriverNameMysql      = "mysql"
	DriverNamePostgresql = "postgres"
	DriverNameSqlServer  = "sqlserver"
	DriverNameSqlite3    = "sqlite3"
)

// NewStorage 根据sql.DB创建对应的Storage
func NewStorage(db *sql.DB) (storage.Storage, error) {
	if db == nil {
		return nil, fmt.Errorf("db can not nil")
	}
	connectionManager := storage.NewFixedSqlDBConnectionManager(db)
	return NewStorageBySqlDb(db, connectionManager)
}

// NewStorageBySqlDb 根据sql.DB和连接管理器创建对应的Storage
// 历史上这就是该函数一直对外暴露的名字（go-sqldb-storage/coverage.html、
// go-sqldb-locks/sqldb_locks_test.go 以及 beego/gorm/xorm/sqlx/sqldb 五个 locks
// 仓库全部调用此名）；曾有工作区改动把它内联进 NewStorage 导致符号消失，本次恢复为
// 独立函数，NewStorage 改为委托它实现，行为与原来完全一致（含 nil db 显式报错）。
func NewStorageBySqlDb(db *sql.DB, connectionManager storage.ConnectionManager[*sql.DB]) (storage.Storage, error) {
	return NewStorageBySqlDbWithOptions(context.Background(), db, connectionManager, nil)
}

// NewStorageBySqlDbWithOptions 根据sql.DB与连接管理器创建 Storage，并透传可选参数。
//
// 与 NewStorageByDriverNameWithOptions 的区别：驱动名靠 sql.DB 的 driver 类型
// 自动识别，调用方不必自己判断方言（gorm/sqlx/xorm/beego 的兜底路径均走这里）。
func NewStorageBySqlDbWithOptions(ctx context.Context, db *sql.DB, connectionManager storage.ConnectionManager[*sql.DB], options *SqlDbStorageOptions) (storage.Storage, error) {
	if db == nil {
		return nil, fmt.Errorf("db can not nil")
	}
	driverName, err := GetDriverNameForSqlDb(db)
	if err != nil {
		return nil, err
	}
	return NewStorageByDriverNameWithOptions(ctx, driverName, connectionManager, options)
}

// NewStorageByConnectionManager 从sql.DB的连接管理器中创建Storage
func NewStorageByConnectionManager(ctx context.Context, connectionManager storage.ConnectionManager[*sql.DB]) (sqlDbStorage storage.Storage, returnError error) {

	// 从连接池中获取sql.DB
	db, err := connectionManager.Take(ctx)
	if err != nil {
		return nil, err
	}
	defer func(connectionManager storage.ConnectionManager[*sql.DB], ctx context.Context, connection *sql.DB) {
		err := connectionManager.Return(ctx, connection)
		if err != nil && returnError == nil {
			returnError = err
		}
	}(connectionManager, ctx, db)

	// 释放掉
	driverName, err := GetDriverNameForSqlDb(db)
	if err != nil {
		return nil, err
	}
	return NewStorageByDriverName(driverName, connectionManager)
}

// NewStorageByDriverName 根据驱动名称创建对应的Storage
func NewStorageByDriverName(driverName string, connectionManager storage.ConnectionManager[*sql.DB]) (storage.Storage, error) {
	return NewStorageByDriverNameWithOptions(context.Background(), driverName, connectionManager, nil)
}

// SqlDbStorageOptions 是所有 SQL 驱动共用的一组可选参数。
//
// 目前只包含时间源：beego/gorm/sqlx/xorm 四个封装仓最终都经由
// NewStorageByDriverName 建 Storage，它们的包装结构体（orm.DB / gorm.DB /
// sqlx.DB / xorm.Engine）没有地方放 TimeProvider，于是这几个便利封装根本
// 无法注入 NTP 时间源——只能依赖数据库服务端时钟。
type SqlDbStorageOptions struct {
	// TimeProvider 可选的外部时间源（如 go-ntp-time-provider）。
	// 设置后底层 Storage 的 GetTime 直接走它，不再查询数据库服务端时间。
	// 传 nil 表示用数据库服务端时间。
	TimeProvider storage.TimeProvider
}

// NewSqlDbStorageOptions 创建一组默认可选参数（TimeProvider 为 nil，即走数据库时间）。
func NewSqlDbStorageOptions() *SqlDbStorageOptions {
	return &SqlDbStorageOptions{}
}

// SetTimeProvider 注入外部时间源，见字段 TimeProvider 的说明。
func (x *SqlDbStorageOptions) SetTimeProvider(timeProvider storage.TimeProvider) *SqlDbStorageOptions {
	x.TimeProvider = timeProvider
	return x
}

// NewStorageByDriverNameWithOptions 根据驱动名称创建 Storage，并透传可选参数。
//
// options 可为 nil（等价于 NewStorageByDriverName）。ctx 用于初始化建表。
func NewStorageByDriverNameWithOptions(ctx context.Context, driverName string, connectionManager storage.ConnectionManager[*sql.DB], options *SqlDbStorageOptions) (storage.Storage, error) {
	var timeProvider storage.TimeProvider
	if options != nil {
		timeProvider = options.TimeProvider
	}
	if ctx == nil {
		ctx = context.Background()
	}
	switch driverName {
	case DriverNameMysql:
		opts := mysql_storage.NewMysqlStorageOptions().
			SetConnectionManager(connectionManager).
			SetTimeProvider(timeProvider)
		return mysql_storage.NewMysqlStorage(ctx, opts)
	case DriverNamePostgresql:
		opts := postgresql_storage.NewPostgresqlStorageOptions().
			SetConnectionManager(connectionManager).
			SetTimeProvider(timeProvider)
		return postgresql_storage.NewPostgresqlStorage(ctx, opts)
	case DriverNameSqlServer:
		opts := sqlserver_storage.NewSqlServerStorageOptions().
			SetConnectionManager(connectionManager).
			SetTimeProvider(timeProvider)
		return sqlserver_storage.NewSqlServerStorage(ctx, opts)
	case DriverNameSqlite3:
		opts := sqlite3_storage.NewSqlite3StorageOptions().
			SetConnectionManager(connectionManager).
			SetTimeProvider(timeProvider)
		return sqlite3_storage.NewSqlite3Storage(ctx, opts)
	default:
		return nil, fmt.Errorf("do not suppoort driver name %s", driverName)
	}
}

// GetDriverNameForSqlDb 根据sql.Driver的不同实现来识别驱动的名称
func GetDriverNameForSqlDb(db *sql.DB) (string, error) {
	switch db.Driver().(type) {
	case *mysql.MySQLDriver:
		return DriverNameMysql, nil
	case *pq.Driver:
		return DriverNamePostgresql, nil
	case *mssql.Driver:
		return DriverNameSqlServer, nil
	case *sqlite3.SQLiteDriver:
		return DriverNameSqlite3, nil
	default:
		return "", fmt.Errorf("do not support driver %s", reflect.TypeOf(db.Driver()).Name())
	}
}
