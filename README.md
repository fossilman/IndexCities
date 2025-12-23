# Geonames 数据同步工具

这个工具用于从 Geonames 网站下载数据并同步到 MySQL 数据库。

## 功能

- 下载 `countryInfo.txt` 和 `timeZones.txt` 文件
- 解析并插入国家信息和时区数据到 MySQL 数据库
- 自动查找并应用最新的 `modifications-<date>.txt` 文件进行数据更新
- 自动查找并应用最新的 `deletes-<date>.txt` 文件进行数据删除
- 生成详细的 changelog 日志，记录所有增删改操作

## 安装

```bash
npm install
```

## 配置

1. 复制 `.env.example` 文件为 `.env`：
```bash
cp .env.example .env
```

2. 编辑 `.env` 文件，配置 MySQL 数据库连接信息：
```env
DB_HOST=localhost
DB_PORT=3306
DB_USER=root
DB_PASSWORD=your_password
DB_NAME=geonames
```

3. 确保 MySQL 数据库已创建（脚本会自动创建表结构）

## 使用方法

### 同步数据

```bash
npm start
```

### 清空数据

清空数据库中的所有数据（会保留表结构）：

```bash
npm run clear
```

或者

```bash
node index.js clear
```

**注意**: 清空操作会删除所有 countryInfo 和 timeZones 表中的数据，操作会记录到 changelog 日志中。

## 数据库结构

### countryInfo 表
存储国家信息，包括 ISO 代码、国家名称、首都、人口、面积等。

### timeZones 表
存储时区信息，包括国家代码、时区 ID、GMT 偏移量等。

## Changelog 日志

每次执行同步操作时，会在 `logs/` 目录下生成一个 JSON 格式的 changelog 文件，文件名格式为 `changelog-YYYY-MM-DDTHH-MM-SS.json`。

日志文件包含：
- 会话 ID
- 开始和结束时间
- 总操作数
- 详细的操作记录（INSERT、UPDATE、DELETE）

每个操作记录包含：
- 时间戳
- 操作类型
- 表名
- 操作的数据

## 文件说明

- `index.js` - 主程序文件
- `.env` - 数据库配置文件（需要自行创建）
- `data/` - 下载的数据文件目录
- `logs/` - Changelog 日志文件目录

## 注意事项

- 首次运行会下载所有必需的文件
- 程序会自动查找最新的 modifications 和 deletes 文件
- 需要先创建 MySQL 数据库（表结构会自动创建）
- 所有数据库操作都会记录到 changelog 日志中

