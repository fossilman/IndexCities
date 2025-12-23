import axios from 'axios';
import * as cheerio from 'cheerio';
import mysql from 'mysql2/promise';
import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';
import { createWriteStream } from 'fs';
import { pipeline } from 'stream/promises';
import { Readable } from 'stream';
import dotenv from 'dotenv';
import AdmZip from 'adm-zip';
import { fetch } from 'undici';

dotenv.config();

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const GEONAMES_BASE_URL = 'https://download.geonames.org/export/dump/';
const DATA_DIR = path.join(__dirname, 'data');
const LOG_DIR = path.join(__dirname, 'logs');

// 确保目录存在
if (!fs.existsSync(DATA_DIR)) {
  fs.mkdirSync(DATA_DIR, { recursive: true });
}
if (!fs.existsSync(LOG_DIR)) {
  fs.mkdirSync(LOG_DIR, { recursive: true });
}

// MySQL 连接配置
const dbConfig = {
  host: process.env.DB_HOST || 'localhost',
  port: parseInt(process.env.DB_PORT || '3306'),
  user: process.env.DB_USER || 'root',
  password: process.env.DB_PASSWORD || '',
  database: process.env.DB_NAME || 'geonames',
  waitForConnections: true,
  connectionLimit: 10,
  queueLimit: 0,
};

// Changelog 日志
class Changelog {
  constructor() {
    const timestamp = new Date().toISOString().replace(/[:.]/g, '-').slice(0, -5);
    this.logFile = path.join(LOG_DIR, `changelog-${timestamp}.json`);
    this.logs = [];
    this.sessionId = `sync-${Date.now()}`;
  }

  log(operation, table, data) {
    const logEntry = {
      timestamp: new Date().toISOString(),
      sessionId: this.sessionId,
      operation, // 'INSERT', 'UPDATE', 'DELETE'
      table,
      data,
    };
    this.logs.push(logEntry);
    return logEntry;
  }

  async save() {
    const logData = {
      sessionId: this.sessionId,
      startTime: this.logs[0]?.timestamp || new Date().toISOString(),
      endTime: new Date().toISOString(),
      totalOperations: this.logs.length,
      operations: this.logs,
    };

    fs.writeFileSync(this.logFile, JSON.stringify(logData, null, 2), 'utf-8');
    console.log(`\nChangelog 已保存到: ${this.logFile}`);
    console.log(`总计操作数: ${this.logs.length}`);
  }
}

// 初始化数据库
async function initDatabase(connection) {
  // countryInfo 表
  await connection.execute(`
    CREATE TABLE IF NOT EXISTS countryInfo (
      iso VARCHAR(2) PRIMARY KEY,
      iso3 VARCHAR(3),
      isoNumeric VARCHAR(3),
      fips VARCHAR(2),
      country VARCHAR(200),
      capital VARCHAR(200),
      area DECIMAL(15, 2),
      population BIGINT,
      continent VARCHAR(2),
      tld VARCHAR(10),
      currencyCode VARCHAR(3),
      currencyName VARCHAR(50),
      phone VARCHAR(20),
      postalCodeFormat VARCHAR(100),
      postalCodeRegex VARCHAR(200),
      languages VARCHAR(200),
      geonameid INT,
      neighbours VARCHAR(200),
      equivalentFipsCode VARCHAR(10),
      updated_at DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      INDEX idx_iso (iso),
      INDEX idx_continent (continent)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
  `);

  // timeZones 表
  await connection.execute(`
    CREATE TABLE IF NOT EXISTS timeZones (
      countryCode VARCHAR(2),
      timeZoneId VARCHAR(100),
      gmtOffset DECIMAL(5, 2),
      dstOffset DECIMAL(5, 2),
      rawOffset DECIMAL(5, 2),
      updated_at DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      PRIMARY KEY (countryCode, timeZoneId),
      INDEX idx_countryCode (countryCode)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
  `);

  // cities 表
  await connection.execute(`
    CREATE TABLE IF NOT EXISTS cities (
      geonameid INT PRIMARY KEY,
      name VARCHAR(200),
      asciiname VARCHAR(200),
      alternatenames TEXT,
      latitude DECIMAL(10, 7),
      longitude DECIMAL(10, 7),
      featureClass VARCHAR(1),
      featureCode VARCHAR(10),
      countryCode VARCHAR(2),
      cc2 VARCHAR(200),
      admin1Code VARCHAR(20),
      admin2Code VARCHAR(80),
      admin3Code VARCHAR(20),
      admin4Code VARCHAR(20),
      population BIGINT,
      elevation INT,
      dem INT,
      timezone VARCHAR(40),
      modificationDate DATE,
      updated_at DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      INDEX idx_name (name),
      INDEX idx_countryCode (countryCode),
      INDEX idx_latitude_longitude (latitude, longitude),
      INDEX idx_population (population)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
  `);

  console.log('数据库初始化完成');
}

// 格式化文件大小
function formatBytes(bytes) {
  if (bytes === 0) return '0 Bytes';
  const k = 1024;
  const sizes = ['Bytes', 'KB', 'MB', 'GB'];
  const i = Math.floor(Math.log(bytes) / Math.log(k));
  return Math.round((bytes / Math.pow(k, i)) * 100) / 100 + ' ' + sizes[i];
}

// 显示进度条
function showProgress(current, total, filename) {
  if (total > 0) {
    const percentage = Math.round((current / total) * 100);
    const barLength = 30;
    const filledLength = Math.round((barLength * current) / total);
    const bar = '█'.repeat(filledLength) + '░'.repeat(barLength - filledLength);
    const currentFormatted = formatBytes(current);
    const totalFormatted = formatBytes(total);
    
    process.stdout.write(`\r${filename}: [${bar}] ${percentage}% (${currentFormatted}/${totalFormatted})`);
    
    if (current >= total) {
      process.stdout.write('\n');
    }
  } else {
    // 如果没有总大小，只显示已下载的字节数
    const currentFormatted = formatBytes(current);
    process.stdout.write(`\r${filename}: 已下载 ${currentFormatted}...`);
  }
}

// 下载文件（使用 undici 优化性能）
async function downloadFile(url, filepath) {
  const filename = path.basename(filepath);
  console.log(`正在下载: ${url}`);
  const response = await fetch(url);
  
  if (!response.ok) {
    throw new Error(`下载失败: ${response.status} ${response.statusText}`);
  }

  const totalLength = parseInt(response.headers.get('content-length') || '0', 10);
  let downloadedLength = 0;

  // 创建写入流
  const writer = createWriteStream(filepath);

  // 使用 undici 的流式读取，直接处理 ReadableStream
  const reader = response.body.getReader();
  
  try {
    while (true) {
      const { done, value } = await reader.read();
      
      if (done) {
        break;
      }
      
      downloadedLength += value.length;
      showProgress(downloadedLength, totalLength, filename);
      
      // 将 Uint8Array 转换为 Buffer 并写入文件
      const buffer = Buffer.from(value);
      await new Promise((resolve, reject) => {
        writer.write(buffer, (error) => {
          if (error) reject(error);
          else resolve();
        });
      });
    }
    
    // 关闭写入流
    await new Promise((resolve, reject) => {
      writer.end((error) => {
        if (error) reject(error);
        else resolve();
      });
    });
    
    // 显示最终状态
    if (totalLength > 0) {
      showProgress(totalLength, totalLength, filename);
    } else {
      const finalSize = formatBytes(downloadedLength);
      process.stdout.write(`\r${filename}: 下载完成 (${finalSize})\n`);
    }
    
    console.log(`下载完成: ${filepath}`);
  } catch (error) {
    writer.destroy();
    throw error;
  }
}

// 解压 ZIP 文件
async function extractZip(zipPath, extractDir) {
  console.log(`正在解压: ${zipPath}`);
  
  // 检查文件是否存在
  if (!fs.existsSync(zipPath)) {
    throw new Error(`ZIP 文件不存在: ${zipPath}`);
  }
  
  // 检查文件大小
  const stats = fs.statSync(zipPath);
  if (stats.size === 0) {
    throw new Error(`ZIP 文件为空: ${zipPath}`);
  }
  
  try {
    // 使用绝对路径
    const absoluteZipPath = path.resolve(zipPath);
    const absoluteExtractDir = path.resolve(extractDir);
    
    // 读取文件内容并创建 AdmZip 实例
    const zipBuffer = fs.readFileSync(absoluteZipPath);
    const zip = new AdmZip(zipBuffer);
    
    zip.extractAllTo(absoluteExtractDir, true);
    console.log(`解压完成: ${absoluteExtractDir}`);
    
    // 返回解压后的文件列表
    const entries = zip.getEntries();
    return entries.map(entry => entry.entryName);
  } catch (error) {
    console.error(`解压失败: ${error.message}`);
    throw new Error(`解压 ZIP 文件失败: ${error.message}`);
  }
}

// 获取页面上的文件列表
async function getFileList() {
  console.log('正在获取文件列表...');
  const response = await axios.get(GEONAMES_BASE_URL);
  const $ = cheerio.load(response.data);
  const files = [];

  $('a').each((i, elem) => {
    const href = $(elem).attr('href');
    if (href) {
      files.push(href);
    }
  });

  return files;
}

// 解析 countryInfo.txt
function parseCountryInfo(filepath) {
  console.log('正在解析 countryInfo.txt...');
  const content = fs.readFileSync(filepath, 'utf-8');
  const lines = content.split('\n');
  const countries = [];

  for (const line of lines) {
    // 跳过注释行
    if (line.startsWith('#')) continue;
    if (!line.trim()) continue;

    const parts = line.split('\t');
    if (parts.length < 19) continue;

    countries.push({
      iso: parts[0] || null,
      iso3: parts[1] || null,
      isoNumeric: parts[2] || null,
      fips: parts[3] || null,
      country: parts[4] || null,
      capital: parts[5] || null,
      area: parts[6] ? parseFloat(parts[6]) : null,
      population: parts[7] ? parseInt(parts[7]) : null,
      continent: parts[8] || null,
      tld: parts[9] || null,
      currencyCode: parts[10] || null,
      currencyName: parts[11] || null,
      phone: parts[12] || null,
      postalCodeFormat: parts[13] || null,
      postalCodeRegex: parts[14] || null,
      languages: parts[15] || null,
      geonameid: parts[16] ? parseInt(parts[16]) : null,
      neighbours: parts[17] || null,
      equivalentFipsCode: parts[18] || null,
    });
  }

  return countries;
}

// 解析 timeZones.txt
function parseTimeZones(filepath) {
  console.log('正在解析 timeZones.txt...');
  const content = fs.readFileSync(filepath, 'utf-8');
  const lines = content.split('\n');
  const timeZones = [];

  for (const line of lines) {
    if (!line.trim()) continue;

    const parts = line.split('\t');
    if (parts.length < 5) continue;

    timeZones.push({
      countryCode: parts[0] || null,
      timeZoneId: parts[1] || null,
      gmtOffset: parts[2] ? parseFloat(parts[2]) : null,
      dstOffset: parts[3] ? parseFloat(parts[3]) : null,
      rawOffset: parts[4] ? parseFloat(parts[4]) : null,
    });
  }

  return timeZones;
}

// 解析 cities 文件
function parseCities(filepath) {
  console.log('正在解析 cities 文件...');
  const content = fs.readFileSync(filepath, 'utf-8');
  const lines = content.split('\n');
  const cities = [];

  for (const line of lines) {
    if (line.startsWith('#')) continue;
    if (!line.trim()) continue;

    const parts = line.split('\t');
    if (parts.length < 19) continue;

    cities.push({
      geonameid: parts[0] ? parseInt(parts[0]) : null,
      name: parts[1] || null,
      asciiname: parts[2] || null,
      alternatenames: parts[3] || null,
      latitude: parts[4] ? parseFloat(parts[4]) : null,
      longitude: parts[5] ? parseFloat(parts[5]) : null,
      featureClass: parts[6] || null,
      featureCode: parts[7] || null,
      countryCode: parts[8] || null,
      cc2: parts[9] || null,
      admin1Code: parts[10] || null,
      admin2Code: parts[11] || null,
      admin3Code: parts[12] || null,
      admin4Code: parts[13] || null,
      population: parts[14] ? parseInt(parts[14]) : null,
      elevation: parts[15] ? parseInt(parts[15]) : null,
      dem: parts[16] ? parseInt(parts[16]) : null,
      timezone: parts[17] || null,
      modificationDate: parts[18] || null,
    });
  }

  return cities;
}

// 插入 countryInfo 数据（批量插入）
async function insertCountryInfo(connection, countries, changelog) {
  console.log(`正在批量插入 ${countries.length} 条国家信息...`);
  
  const baseSql = `
    INSERT INTO countryInfo (
      iso, iso3, isoNumeric, fips, country, capital, area, population,
      continent, tld, currencyCode, currencyName, phone, postalCodeFormat,
      postalCodeRegex, languages, geonameid, neighbours, equivalentFipsCode
    ) VALUES
  `;
  
  const updateSql = `
    ON DUPLICATE KEY UPDATE
      iso3 = VALUES(iso3),
      isoNumeric = VALUES(isoNumeric),
      fips = VALUES(fips),
      country = VALUES(country),
      capital = VALUES(capital),
      area = VALUES(area),
      population = VALUES(population),
      continent = VALUES(continent),
      tld = VALUES(tld),
      currencyCode = VALUES(currencyCode),
      currencyName = VALUES(currencyName),
      phone = VALUES(phone),
      postalCodeFormat = VALUES(postalCodeFormat),
      postalCodeRegex = VALUES(postalCodeRegex),
      languages = VALUES(languages),
      geonameid = VALUES(geonameid),
      neighbours = VALUES(neighbours),
      equivalentFipsCode = VALUES(equivalentFipsCode),
      updated_at = CURRENT_TIMESTAMP
  `;

  const batchSize = 100;
  let insertCount = 0;
  let updateCount = 0;
  const validCountries = countries.filter(c => c.iso);

  for (let i = 0; i < validCountries.length; i += batchSize) {
    const batch = validCountries.slice(i, i + batchSize);
    const values = [];
    const placeholders = [];

    for (const country of batch) {
      placeholders.push('(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)');
      values.push(
        country.iso,
        country.iso3,
        country.isoNumeric,
        country.fips,
        country.country,
        country.capital,
        country.area,
        country.population,
        country.continent,
        country.tld,
        country.currencyCode,
        country.currencyName,
        country.phone,
        country.postalCodeFormat,
        country.postalCodeRegex,
        country.languages,
        country.geonameid,
        country.neighbours,
        country.equivalentFipsCode
      );
    }

    try {
      const sql = baseSql + placeholders.join(',') + updateSql;
      const [result] = await connection.execute(sql, values);
      
      // 检查哪些是新增，哪些是更新（需要查询现有记录）
      const isos = batch.map(c => c.iso);
      const placeholders3 = isos.map(() => '?').join(',');
      const [existing] = await connection.execute(
        `SELECT iso FROM countryInfo WHERE iso IN (${placeholders3})`,
        isos
      );
      const existingIsos = new Set(existing.map(r => r.iso));
      
      for (const country of batch) {
        if (existingIsos.has(country.iso)) {
          updateCount++;
          changelog.log('UPDATE', 'countryInfo', { iso: country.iso });
        } else {
          insertCount++;
          changelog.log('INSERT', 'countryInfo', { iso: country.iso });
        }
      }
    } catch (error) {
      console.error(`批量插入国家信息失败 (批次 ${Math.floor(i / batchSize) + 1}):`, error.message);
      // 如果批量插入失败，回退到单条插入
      for (const country of batch) {
        try {
          const singleSql = baseSql + '(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)' + updateSql;
          await connection.execute(singleSql, [
            country.iso, country.iso3, country.isoNumeric, country.fips,
            country.country, country.capital, country.area, country.population,
            country.continent, country.tld, country.currencyCode, country.currencyName,
            country.phone, country.postalCodeFormat, country.postalCodeRegex,
            country.languages, country.geonameid, country.neighbours, country.equivalentFipsCode
          ]);
          insertCount++;
          changelog.log('INSERT', 'countryInfo', { iso: country.iso });
        } catch (singleError) {
          console.error(`插入国家信息失败 (${country.iso}):`, singleError.message);
        }
      }
    }
  }

  console.log(`国家信息插入完成: 新增 ${insertCount} 条, 更新 ${updateCount} 条`);
}

// 插入 timeZones 数据（批量插入）
async function insertTimeZones(connection, timeZones, changelog) {
  console.log(`正在批量插入 ${timeZones.length} 条时区信息...`);
  
  const baseSql = `
    INSERT INTO timeZones (
      countryCode, timeZoneId, gmtOffset, dstOffset, rawOffset
    ) VALUES
  `;
  
  const updateSql = `
    ON DUPLICATE KEY UPDATE
      gmtOffset = VALUES(gmtOffset),
      dstOffset = VALUES(dstOffset),
      rawOffset = VALUES(rawOffset),
      updated_at = CURRENT_TIMESTAMP
  `;

  const batchSize = 200;
  let insertCount = 0;
  let updateCount = 0;
  const validTimeZones = timeZones.filter(tz => tz.countryCode && tz.timeZoneId);

  for (let i = 0; i < validTimeZones.length; i += batchSize) {
    const batch = validTimeZones.slice(i, i + batchSize);
    const values = [];
    const placeholders = [];

    for (const tz of batch) {
      placeholders.push('(?, ?, ?, ?, ?)');
      values.push(
        tz.countryCode,
        tz.timeZoneId,
        tz.gmtOffset,
        tz.dstOffset,
        tz.rawOffset
      );
    }

    try {
      const sql = baseSql + placeholders.join(',') + updateSql;
      const [result] = await connection.execute(sql, values);
      
      // 检查哪些是新增，哪些是更新
      const keys = batch.map(tz => [tz.countryCode, tz.timeZoneId]);
      const placeholders2 = keys.map(() => '(?, ?)').join(',');
      const values2 = keys.flat();
      const [existing] = await connection.execute(
        `SELECT countryCode, timeZoneId FROM timeZones WHERE (countryCode, timeZoneId) IN (${placeholders2})`,
        values2
      );
      const existingKeys = new Set(existing.map(r => `${r.countryCode}:${r.timeZoneId}`));
      
      for (const tz of batch) {
        const key = `${tz.countryCode}:${tz.timeZoneId}`;
        if (existingKeys.has(key)) {
          updateCount++;
          changelog.log('UPDATE', 'timeZones', tz);
        } else {
          insertCount++;
          changelog.log('INSERT', 'timeZones', tz);
        }
      }
    } catch (error) {
      console.error(`批量插入时区信息失败 (批次 ${Math.floor(i / batchSize) + 1}):`, error.message);
      // 回退到单条插入
      for (const tz of batch) {
        try {
          const singleSql = baseSql + '(?, ?, ?, ?, ?)' + updateSql;
          await connection.execute(singleSql, [
            tz.countryCode, tz.timeZoneId, tz.gmtOffset, tz.dstOffset, tz.rawOffset
          ]);
          insertCount++;
          changelog.log('INSERT', 'timeZones', tz);
        } catch (singleError) {
          console.error(`插入时区信息失败 (${tz.countryCode}/${tz.timeZoneId}):`, singleError.message);
        }
      }
    }
  }

  console.log(`时区信息插入完成: 新增 ${insertCount} 条, 更新 ${updateCount} 条`);
}

// 插入 cities 数据（批量插入）
async function insertCities(connection, cities, changelog) {
  console.log(`正在批量插入 ${cities.length} 条城市信息...`);
  
  const baseSql = `
    INSERT INTO cities (
      geonameid, name, asciiname, alternatenames, latitude, longitude,
      featureClass, featureCode, countryCode, cc2, admin1Code, admin2Code,
      admin3Code, admin4Code, population, elevation, dem, timezone, modificationDate
    ) VALUES
  `;
  
  const updateSql = `
    ON DUPLICATE KEY UPDATE
      name = VALUES(name),
      asciiname = VALUES(asciiname),
      alternatenames = VALUES(alternatenames),
      latitude = VALUES(latitude),
      longitude = VALUES(longitude),
      featureClass = VALUES(featureClass),
      featureCode = VALUES(featureCode),
      countryCode = VALUES(countryCode),
      cc2 = VALUES(cc2),
      admin1Code = VALUES(admin1Code),
      admin2Code = VALUES(admin2Code),
      admin3Code = VALUES(admin3Code),
      admin4Code = VALUES(admin4Code),
      population = VALUES(population),
      elevation = VALUES(elevation),
      dem = VALUES(dem),
      timezone = VALUES(timezone),
      modificationDate = VALUES(modificationDate),
      updated_at = CURRENT_TIMESTAMP
  `;

  const batchSize = 500; // 批量大小
  let insertCount = 0;
  let updateCount = 0;
  const validCities = cities.filter(c => c.geonameid);

  for (let i = 0; i < validCities.length; i += batchSize) {
    const batch = validCities.slice(i, i + batchSize);
    const values = [];
    const placeholders = [];

    for (const city of batch) {
      placeholders.push('(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)');
      values.push(
        city.geonameid,
        city.name,
        city.asciiname,
        city.alternatenames,
        city.latitude,
        city.longitude,
        city.featureClass,
        city.featureCode,
        city.countryCode,
        city.cc2,
        city.admin1Code,
        city.admin2Code,
        city.admin3Code,
        city.admin4Code,
        city.population,
        city.elevation,
        city.dem,
        city.timezone,
        city.modificationDate
      );
    }

    try {
      const sql = baseSql + placeholders.join(',') + updateSql;
      const [result] = await connection.execute(sql, values);
      
      // 检查哪些是新增，哪些是更新（批量查询）
      const geonameids = batch.map(c => c.geonameid);
      const placeholders2 = geonameids.map(() => '?').join(',');
      const [existing] = await connection.execute(
        `SELECT geonameid FROM cities WHERE geonameid IN (${placeholders2})`,
        geonameids
      );
      const existingIds = new Set(existing.map(r => r.geonameid));
      
      for (const city of batch) {
        if (existingIds.has(city.geonameid)) {
          updateCount++;
          changelog.log('UPDATE', 'cities', { geonameid: city.geonameid, name: city.name });
        } else {
          insertCount++;
          changelog.log('INSERT', 'cities', { geonameid: city.geonameid, name: city.name });
        }
      }
    } catch (error) {
      console.error(`批量插入城市信息失败 (批次 ${Math.floor(i / batchSize) + 1}):`, error.message);
      // 如果批量插入失败，回退到单条插入
      for (const city of batch) {
        try {
          const singleSql = baseSql + '(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)' + updateSql;
          await connection.execute(singleSql, [
            city.geonameid, city.name, city.asciiname, city.alternatenames,
            city.latitude, city.longitude, city.featureClass, city.featureCode,
            city.countryCode, city.cc2, city.admin1Code, city.admin2Code,
            city.admin3Code, city.admin4Code, city.population, city.elevation,
            city.dem, city.timezone, city.modificationDate
          ]);
          insertCount++;
          changelog.log('INSERT', 'cities', { geonameid: city.geonameid, name: city.name });
        } catch (singleError) {
          console.error(`插入城市信息失败 (${city.geonameid}/${city.name}):`, singleError.message);
        }
      }
    }

    // 显示进度
    if ((i + batchSize) % 5000 === 0 || i + batchSize >= validCities.length) {
      console.log(`  已处理 ${Math.min(i + batchSize, validCities.length)} / ${validCities.length} 条记录...`);
    }
  }

  console.log(`城市信息插入完成: 新增 ${insertCount} 条, 更新 ${updateCount} 条`);
}

// 解析 modifications 文件
function parseModifications(filepath) {
  console.log('正在解析 modifications 文件...');
  const content = fs.readFileSync(filepath, 'utf-8');
  const lines = content.split('\n');
  const modifications = [];

  for (const line of lines) {
    if (line.startsWith('#')) continue;
    if (!line.trim()) continue;

    const parts = line.split('\t');
    if (parts.length < 2) continue;

    // modifications 文件格式可能不同，这里假设是 countryInfo 格式
    if (parts.length >= 19) {
      modifications.push({
        type: 'countryInfo',
        data: {
          iso: parts[0] || null,
          iso3: parts[1] || null,
          isoNumeric: parts[2] || null,
          fips: parts[3] || null,
          country: parts[4] || null,
          capital: parts[5] || null,
          area: parts[6] ? parseFloat(parts[6]) : null,
          population: parts[7] ? parseInt(parts[7]) : null,
          continent: parts[8] || null,
          tld: parts[9] || null,
          currencyCode: parts[10] || null,
          currencyName: parts[11] || null,
          phone: parts[12] || null,
          postalCodeFormat: parts[13] || null,
          postalCodeRegex: parts[14] || null,
          languages: parts[15] || null,
          geonameid: parts[16] ? parseInt(parts[16]) : null,
          neighbours: parts[17] || null,
          equivalentFipsCode: parts[18] || null,
        },
      });
    }
  }

  return modifications;
}

// 应用 modifications
async function applyModifications(connection, modifications, changelog) {
  console.log(`正在应用 ${modifications.length} 条修改...`);
  
  const updateSql = `
    UPDATE countryInfo SET
      iso3 = ?, isoNumeric = ?, fips = ?, country = ?, capital = ?,
      area = ?, population = ?, continent = ?, tld = ?, currencyCode = ?,
      currencyName = ?, phone = ?, postalCodeFormat = ?, postalCodeRegex = ?,
      languages = ?, geonameid = ?, neighbours = ?, equivalentFipsCode = ?,
      updated_at = CURRENT_TIMESTAMP
    WHERE iso = ?
  `;

  let updateCount = 0;

  for (const mod of modifications) {
    if (mod.type === 'countryInfo' && mod.data.iso) {
      try {
        const [result] = await connection.execute(updateSql, [
          mod.data.iso3,
          mod.data.isoNumeric,
          mod.data.fips,
          mod.data.country,
          mod.data.capital,
          mod.data.area,
          mod.data.population,
          mod.data.continent,
          mod.data.tld,
          mod.data.currencyCode,
          mod.data.currencyName,
          mod.data.phone,
          mod.data.postalCodeFormat,
          mod.data.postalCodeRegex,
          mod.data.languages,
          mod.data.geonameid,
          mod.data.neighbours,
          mod.data.equivalentFipsCode,
          mod.data.iso,
        ]);

        if (result.affectedRows > 0) {
          updateCount++;
          changelog.log('UPDATE', 'countryInfo', mod.data);
        }
      } catch (error) {
        console.error(`更新失败 (${mod.data.iso}):`, error.message);
      }
    }
  }

  console.log(`修改应用完成: 更新 ${updateCount} 条记录`);
}

// 解析 deletes 文件
function parseDeletes(filepath) {
  console.log('正在解析 deletes 文件...');
  const content = fs.readFileSync(filepath, 'utf-8');
  const lines = content.split('\n');
  const deletes = [];

  for (const line of lines) {
    if (line.startsWith('#')) continue;
    if (!line.trim()) continue;

    const parts = line.split('\t');
    // 假设第一列是 ISO 代码
    if (parts[0]) {
      deletes.push(parts[0].trim());
    }
  }

  return deletes;
}

// 应用 deletes
async function applyDeletes(connection, deletes, changelog) {
  console.log(`正在删除 ${deletes.length} 条记录...`);
  
  const deleteSql = 'DELETE FROM countryInfo WHERE iso = ?';
  let deleteCount = 0;

  for (const iso of deletes) {
    try {
      // 先获取要删除的记录信息用于日志
      const [records] = await connection.execute(
        'SELECT * FROM countryInfo WHERE iso = ?',
        [iso]
      );

      const [result] = await connection.execute(deleteSql, [iso]);

      if (result.affectedRows > 0) {
        deleteCount++;
        changelog.log('DELETE', 'countryInfo', records[0] || { iso });
      }
    } catch (error) {
      console.error(`删除失败 (${iso}):`, error.message);
    }
  }

  console.log(`删除操作完成: 删除 ${deleteCount} 条记录`);
}

// 提取文件名中的日期
function extractDate(filename) {
  // 尝试匹配多种日期格式：
  // 1. YYYYMMDD (8位数字)
  // 2. YYYY-MM-DD (带连字符)
  // 3. YYYYMMDDHHMMSS (14位数字，包含时间)
  // 4. YYYY-MM-DD-HH-MM-SS (带连字符和时间)
  
  // 优先匹配8位或14位数字日期
  const dateMatch = filename.match(/(\d{8}|\d{14})/);
  if (dateMatch) {
    return dateMatch[0];
  }
  
  // 匹配带连字符的日期格式 YYYY-MM-DD
  const dashMatch = filename.match(/(\d{4}-\d{2}-\d{2})/);
  if (dashMatch) {
    // 转换为 YYYYMMDD 格式用于比较
    return dashMatch[0].replace(/-/g, '');
  }
  
  // 匹配带连字符和时间戳的格式
  const fullMatch = filename.match(/(\d{4}-\d{2}-\d{2}(?:-\d{2}-\d{2}-\d{2})?)/);
  if (fullMatch) {
    return fullMatch[0].replace(/-/g, '');
  }
  
  return '';
}

// 查找最新的 modifications 和 deletes 文件
function findLatestFiles(files, baseName) {
  // 匹配文件名：baseName-日期后缀.txt
  // 支持多种日期格式：YYYYMMDD, YYYY-MM-DD, YYYYMMDDHHMMSS 等
  const pattern = new RegExp(`^${baseName}-.*\\.txt$`, 'i');
  const matches = files.filter(f => pattern.test(f));
  
  if (matches.length === 0) return null;

  // 按日期排序，返回最新的
  matches.sort((a, b) => {
    const dateA = extractDate(a);
    const dateB = extractDate(b);
    
    if (!dateA && !dateB) return 0;
    if (!dateA) return 1;
    if (!dateB) return -1;
    
    // 比较日期字符串（较大的日期更新）
    return dateB.localeCompare(dateA);
  });

  return matches[0];
}

// 清空数据库数据
async function clearDatabase() {
  let connection;
  const changelog = new Changelog();

  try {
    console.log('开始清空数据库数据...\n');

    // 连接数据库
    console.log('正在连接 MySQL 数据库...');
    connection = await mysql.createConnection(dbConfig);
    console.log('数据库连接成功\n');

    // 获取清空前的数据统计
    const [countryCount] = await connection.execute('SELECT COUNT(*) as count FROM countryInfo');
    const [timeZoneCount] = await connection.execute('SELECT COUNT(*) as count FROM timeZones');
    const [citiesCount] = await connection.execute('SELECT COUNT(*) as count FROM cities');
    
    const totalCountries = countryCount[0].count;
    const totalTimeZones = timeZoneCount[0].count;
    const totalCities = citiesCount[0].count;

    console.log(`当前数据统计:`);
    console.log(`  - countryInfo: ${totalCountries} 条记录`);
    console.log(`  - timeZones: ${totalTimeZones} 条记录`);
    console.log(`  - cities: ${totalCities} 条记录\n`);

    // 记录删除操作到 changelog
    if (totalCountries > 0) {
      const [countries] = await connection.execute('SELECT * FROM countryInfo');
      for (const country of countries) {
        changelog.log('DELETE', 'countryInfo', country);
      }
    }

    if (totalTimeZones > 0) {
      const [timeZones] = await connection.execute('SELECT * FROM timeZones');
      for (const tz of timeZones) {
        changelog.log('DELETE', 'timeZones', tz);
      }
    }

    if (totalCities > 0) {
      const [cities] = await connection.execute('SELECT * FROM cities LIMIT 10000');
      for (const city of cities) {
        changelog.log('DELETE', 'cities', city);
      }
      // 对于大量城市数据，只记录前10000条到changelog
      if (totalCities > 10000) {
        console.log(`  注意: cities 表有 ${totalCities} 条记录，changelog 仅记录前 10000 条`);
      }
    }

    // 清空表数据
    console.log('正在清空 countryInfo 表...');
    await connection.execute('TRUNCATE TABLE countryInfo');
    console.log('countryInfo 表已清空');

    console.log('正在清空 timeZones 表...');
    await connection.execute('TRUNCATE TABLE timeZones');
    console.log('timeZones 表已清空');

    console.log('正在清空 cities 表...');
    await connection.execute('TRUNCATE TABLE cities');
    console.log('cities 表已清空');

    // 保存 changelog
    await changelog.save();

    console.log('\n数据库清空完成！');
    console.log(`已删除 ${totalCountries} 条国家记录、${totalTimeZones} 条时区记录和 ${totalCities} 条城市记录`);

  } catch (error) {
    console.error('发生错误:', error);
    await changelog.save();
    process.exit(1);
  } finally {
    if (connection) {
      await connection.end();
      console.log('数据库连接已关闭');
    }
  }
}

// 同步国家信息和时区信息
async function syncCountriesAndTimeZones() {
  let connection;
  const changelog = new Changelog();

  try {
    console.log('开始同步 Geonames 国家信息和时区信息...\n');

    // 连接数据库
    console.log('正在连接 MySQL 数据库...');
    connection = await mysql.createConnection(dbConfig);
    console.log('数据库连接成功\n');

    // 初始化数据库
    await initDatabase(connection);

    // 获取文件列表
    const files = await getFileList();

    // 下载 countryInfo.txt
    const countryInfoUrl = GEONAMES_BASE_URL + 'countryInfo.txt';
    const countryInfoPath = path.join(DATA_DIR, 'countryInfo.txt');
    await downloadFile(countryInfoUrl, countryInfoPath);

    // 下载 timeZones.txt
    const timeZonesUrl = GEONAMES_BASE_URL + 'timeZones.txt';
    const timeZonesPath = path.join(DATA_DIR, 'timeZones.txt');
    await downloadFile(timeZonesUrl, timeZonesPath);

    // 解析并插入数据
    const countries = parseCountryInfo(countryInfoPath);
    await insertCountryInfo(connection, countries, changelog);

    const timeZones = parseTimeZones(timeZonesPath);
    await insertTimeZones(connection, timeZones, changelog);

    // 查找并处理 modifications 文件
    const modFile = findLatestFiles(files, 'modifications');
    if (modFile) {
      console.log(`\n找到 modifications 文件: ${modFile}`);
      const modPath = path.join(DATA_DIR, modFile);
      await downloadFile(GEONAMES_BASE_URL + modFile, modPath);
      const modifications = parseModifications(modPath);
      if (modifications.length > 0) {
        await applyModifications(connection, modifications, changelog);
      }
    } else {
      console.log('\n未找到 modifications 文件');
    }

    // 查找并处理 deletes 文件
    const delFile = findLatestFiles(files, 'deletes');
    if (delFile) {
      console.log(`\n找到 deletes 文件: ${delFile}`);
      const delPath = path.join(DATA_DIR, delFile);
      await downloadFile(GEONAMES_BASE_URL + delFile, delPath);
      const deletes = parseDeletes(delPath);
      if (deletes.length > 0) {
        await applyDeletes(connection, deletes, changelog);
      }
    } else {
      console.log('\n未找到 deletes 文件');
    }

    // 保存 changelog
    await changelog.save();

    console.log('\n国家信息和时区信息同步完成！');

  } catch (error) {
    console.error('发生错误:', error);
    await changelog.save();
    process.exit(1);
  } finally {
    if (connection) {
      await connection.end();
      console.log('数据库连接已关闭');
    }
  }
}

// 同步城市信息
async function syncCities() {
  let connection;
  const changelog = new Changelog();

  try {
    console.log('开始同步 Geonames 城市信息...\n');

    // 连接数据库
    console.log('正在连接 MySQL 数据库...');
    connection = await mysql.createConnection(dbConfig);
    console.log('数据库连接成功\n');

    // 初始化数据库（确保表存在）
    await initDatabase(connection);

    // 下载 cities15000.zip
    console.log('开始处理 cities15000.zip...');
    const citiesZipUrl = GEONAMES_BASE_URL + 'cities15000.zip';
    const citiesZipPath = path.join(DATA_DIR, 'cities15000.zip');
    await downloadFile(citiesZipUrl, citiesZipPath);

    // 解压 cities15000.zip
    const extractedFiles = await extractZip(citiesZipPath, DATA_DIR);
    const citiesTxtFile = extractedFiles.find(f => f.endsWith('.txt') && f.includes('cities15000'));
    if (!citiesTxtFile) {
      throw new Error('未找到解压后的 cities15000.txt 文件');
    }
    const citiesPath = path.join(DATA_DIR, citiesTxtFile);

    // 解析并插入城市数据
    const cities = parseCities(citiesPath);
    await insertCities(connection, cities, changelog);

    // 保存 changelog
    await changelog.save();

    console.log('\n城市信息同步完成！');

  } catch (error) {
    console.error('发生错误:', error);
    await changelog.save();
    process.exit(1);
  } finally {
    if (connection) {
      await connection.end();
      console.log('数据库连接已关闭');
    }
  }
}

// 主函数
async function main() {
  // 检查命令行参数
  const args = process.argv.slice(2);
  const command = args[0];

  if (command === 'clear') {
    await clearDatabase();
  } else if (command === 'cities') {
    await syncCities();
  } else if (command === 'countries' || !command) {
    // 默认或 countries 命令：同步国家信息和时区信息
    await syncCountriesAndTimeZones();
  } else {
    console.log('用法:');
    console.log('  node index.js              - 同步国家信息和时区信息（默认）');
    console.log('  node index.js countries     - 同步国家信息和时区信息');
    console.log('  node index.js cities       - 同步城市信息');
    console.log('  node index.js clear        - 清空数据库');
    process.exit(1);
  }
}

// 运行主函数
main();
