import asyncio
import aiohttp
from urllib.parse import quote
import json
from typing import List, Dict, Optional, Set
import pymysql
from datetime import datetime

# 数据库配置
DB_CONFIG = {
    'host': '127.0.0.1',
    'user': 'root',
    'password': '',
    'db': 'py_spider',  # 数据库名
    'charset': 'utf8mb4'
}

# 连接MySQL服务器的基础配置（不指定数据库）
BASE_CONFIG = {
    'host': '127.0.0.1',
    'user': 'root',
    'password': '',
    'charset': 'utf8mb4'
}

# 完整的 headers（保持不变）
headers = {
    "accept": "application/json, text/javascript, */*; q=0.01",
    "accept-language": "zh-CN,zh;q=0.9,en;q=0.8,en-GB;q=0.7,en-US;q=0.6",
    "cache-control": "no-cache",
    "content-type": "application/x-www-form-urlencoded; charset=UTF-8",
    "origin": "https://search.cnki.com.cn",
    "pragma": "no-cache",
    "priority": "u=1, i",
    "referer": "https://search.cnki.com.cn/Search/Result?content=%E6%B8%B8%E6%88%8F",
    "sec-ch-ua": "\"Microsoft Edge\";v=\"147\", \"Not.A/Brand\";v=\"8\", \"Chromium\";v=\"147\"",
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": "\"Windows\"",
    "sec-fetch-dest": "empty",
    "sec-fetch-mode": "cors",
    "sec-fetch-site": "same-origin",
    "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36 Edg/147.0.0.0",
    "x-requested-with": "XMLHttpRequest"
}

cookies = {
    "UM_distinctid": "19d9fc782271242-0105fc7dd8d603-4c657b58-1fa400-19d9fc78228bc9",
    "SID_search": "017049",
    "KEYWORD": "%E6%B8%B8%E6%88%8F",
    "CNZZDATA1257838124": "945162468-1776502160-https%253A%252F%252Fwww.cnki.com.cn%252F%7C1776503447"
}

# 全局集合，用于存储已存在的论文标题
existing_titles: Set[str] = set()


class CNKIDatabase:
    """知网数据库操作类"""

    def __init__(self):
        self.connection = None
        self.cursor = None

    def create_database_if_not_exists(self):
        """如果数据库不存在则创建"""
        try:
            # 先连接到MySQL服务器（不指定数据库）
            temp_conn = pymysql.connect(**BASE_CONFIG)
            temp_cursor = temp_conn.cursor()

            # 检查数据库是否存在
            db_name = DB_CONFIG['db']
            temp_cursor.execute(f"SHOW DATABASES LIKE '{db_name}'")
            result = temp_cursor.fetchone()

            if not result:
                # 数据库不存在，创建它
                print(f"数据库 '{db_name}' 不存在，正在创建...")
                temp_cursor.execute(f"CREATE DATABASE {db_name} CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
                print(f"数据库 '{db_name}' 创建成功")
            else:
                print(f"数据库 '{db_name}' 已存在")

            temp_cursor.close()
            temp_conn.close()
            return True

        except Exception as e:
            print(f"创建数据库失败: {e}")
            return False

    def connect(self):
        """连接数据库（自动创建数据库如果不存在）"""
        # 先确保数据库存在
        if not self.create_database_if_not_exists():
            return False

        # 连接到目标数据库
        try:
            self.connection = pymysql.connect(**DB_CONFIG)
            self.cursor = self.connection.cursor()
            print("数据库连接成功")
            return True
        except Exception as e:
            print(f"数据库连接失败: {e}")
            return False

    def create_table(self):
        """创建论文数据表"""
        sql = """
        CREATE TABLE IF NOT EXISTS cnki_papers (
            id INT PRIMARY KEY AUTO_INCREMENT,
            title VARCHAR(500) NOT NULL COMMENT '论文标题',
            author VARCHAR(200) COMMENT '作者',
            tutor VARCHAR(200) COMMENT '导师',
            source VARCHAR(200) COMMENT '来源期刊/数据库',
            db_source VARCHAR(100) COMMENT '学位类型',
            publish_time VARCHAR(50) COMMENT '发表日期',
            year VARCHAR(20) COMMENT '发表年份',
            keywords TEXT COMMENT '关键词',
            summary TEXT COMMENT '摘要',
            download_count INT DEFAULT 0 COMMENT '下载量',
            quote_count INT DEFAULT 0 COMMENT '引用量',
            url VARCHAR(500) COMMENT '论文链接',
            file_name VARCHAR(200) COMMENT '文件名',
            search_keyword VARCHAR(100) COMMENT '搜索关键词',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
            UNIQUE KEY unique_title (title(255))
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='知网论文信息表'
        """
        try:
            self.cursor.execute(sql)
            self.connection.commit()
            print("数据表创建/检查成功")
            return True
        except Exception as e:
            print(f"创建表失败: {e}")
            return False

    def check_title_exists(self, title: str) -> bool:
        """检查数据库中标题是否已存在"""
        sql = "SELECT COUNT(*) FROM cnki_papers WHERE title = %s"
        try:
            self.cursor.execute(sql, (title,))
            count = self.cursor.fetchone()[0]
            return count > 0
        except Exception as e:
            print(f"检查标题存在性失败: {e}")
            return False

    def load_existing_titles(self):
        """从数据库加载所有已存在的标题到内存集合"""
        sql = "SELECT title FROM cnki_papers"
        try:
            self.cursor.execute(sql)
            results = self.cursor.fetchall()
            for row in results:
                existing_titles.add(row[0])
            print(f"从数据库加载了 {len(existing_titles)} 个已有标题")
            return len(existing_titles)
        except Exception as e:
            print(f"加载已有标题失败: {e}")
            return 0

    def save_paper(self, paper: Dict, search_keyword: str = "") -> bool:
        """保存单篇论文到数据库"""
        sql = """
        INSERT IGNORE INTO cnki_papers (
            title, author, tutor, source, db_source, 
            publish_time, year, keywords, summary, 
            download_count, quote_count, url, file_name, search_keyword
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """

        try:
            self.cursor.execute(sql, (
                paper.get('title', ''),
                paper.get('author', ''),
                paper.get('tutor', ''),
                paper.get('source', ''),
                paper.get('dbSource', ''),
                paper.get('publishTime', ''),
                paper.get('year', ''),
                paper.get('keyWord', ''),
                paper.get('summary', ''),
                int(paper.get('downloadCount', 0)),
                int(paper.get('quoteCount', 0)),
                paper.get('url', ''),
                paper.get('fileName', ''),
                search_keyword
            ))
            self.connection.commit()
            return True
        except Exception as e:
            print(f"保存论文失败 {paper.get('title', '')}: {e}")
            self.connection.rollback()
            return False

    def save_papers_batch(self, papers: List[Dict], search_keyword: str = "") -> int:
        """批量保存论文"""
        if not papers:
            return 0

        sql = """
        INSERT IGNORE INTO cnki_papers (
            title, author, tutor, source, db_source, 
            publish_time, year, keywords, summary, 
            download_count, quote_count, url, file_name, search_keyword
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """

        batch_data = []
        for paper in papers:
            batch_data.append((
                paper.get('title', ''),
                paper.get('author', ''),
                paper.get('tutor', ''),
                paper.get('source', ''),
                paper.get('dbSource', ''),
                paper.get('publishTime', ''),
                paper.get('year', ''),
                paper.get('keyWord', ''),
                paper.get('summary', ''),
                int(paper.get('downloadCount', 0)),
                int(paper.get('quoteCount', 0)),
                paper.get('url', ''),
                paper.get('fileName', ''),
                search_keyword
            ))

        try:
            self.cursor.executemany(sql, batch_data)
            self.connection.commit()
            print(f"批量保存成功: {len(papers)} 篇论文")
            return len(papers)
        except Exception as e:
            print(f"批量保存失败: {e}")
            self.connection.rollback()
            return 0

    def get_statistics(self):
        """获取数据库统计信息"""
        sql = "SELECT COUNT(*) as total, COUNT(DISTINCT title) as unique_titles FROM cnki_papers"
        try:
            self.cursor.execute(sql)
            result = self.cursor.fetchone()
            return {
                'total': result[0],
                'unique_titles': result[1]
            }
        except Exception as e:
            print(f"获取统计信息失败: {e}")
            return None

    def close(self):
        """关闭数据库连接"""
        if self.cursor:
            self.cursor.close()
        if self.connection:
            self.connection.close()
        print("数据库连接已关闭")


def get_data(keyword, page=1):
    return {
        "searchType": "MulityTermsSearch",
        "ArticleType": "0",
        "ReSearch": "",
        "ParamIsNullOrEmpty": "false",
        "Islegal": "false",
        "Content": keyword,
        "Theme": "",
        "Title": "",
        "KeyWd": "",
        "Author": "",
        "SearchFund": "",
        "Originate": "",
        "Summary": "",
        "PublishTimeBegin": "",
        "PublishTimeEnd": "",
        "MapNumber": "",
        "Name": "",
        "Issn": "",
        "Cn": "",
        "Unit": "",
        "Public": "",
        "Boss": "",
        "FirstBoss": "",
        "Catalog": "",
        "Reference": "",
        "Speciality": "",
        "Type": "",
        "Subject": "",
        "SpecialityCode": "",
        "UnitCode": "",
        "Year": "",
        "AcefuthorFilter": "",
        "BossCode": "",
        "Fund": "",
        "Level": "",
        "Elite": "",
        "Organization": "",
        "Order": "1",
        "Page": str(page),
        "PageIndex": "",
        "ExcludeField": "",
        "ZtCode": "",
        "Smarts": ""
    }


async def search_cnki_async(keyword, page=1):
    """异步搜索知网"""
    url = "https://search.cnki.com.cn/api/search/listresult"

    current_cookies = cookies.copy()
    current_cookies["KEYWORD"] = quote(keyword)
    data = get_data(keyword, page)

    async with aiohttp.ClientSession() as session:
        async with session.post(url, headers=headers, cookies=current_cookies, data=data) as response:
            print(f"状态码: {response.status}")
            if response.status == 200:
                result = await response.json()
                return result
            else:
                text = await response.text()
                print(f"错误响应: {text[:200]}")
                return None


def check_title_exists_memory(title: str) -> bool:
    """检查标题是否在内存集合中已存在"""
    cleaned_title = title.strip().replace('~#@', '').replace('@#~', '')
    return cleaned_title in existing_titles


def add_title_to_set(title: str):
    """将标题添加到内存集合中"""
    cleaned_title = title.strip().replace('~#@', '').replace('@#~', '')
    existing_titles.add(cleaned_title)


def parse_papers_enhanced(result, enable_dedup=True):
    """解析论文数据 - 增强版，包含所有字段，支持去重"""
    papers = []
    duplicate_count = 0

    if not result:
        return papers, duplicate_count

    if 'articleList' in result:
        article_list = result['articleList']

        for item in article_list:
            # 清理标题中的特殊标记
            title = item.get('title', '').replace('~#@', '').replace('@#~', '')

            # 去重检查
            if enable_dedup and check_title_exists_memory(title):
                print(f"跳过重复论文: {title[:50]}...")
                duplicate_count += 1
                continue

            # 清理摘要中的特殊标记
            summary = item.get('summary', '').replace('~#@', '').replace('@#~', '')

            paper = {
                'title': title,
                'author': item.get('author', ''),
                'fileName': item.get('fileName', ''),
                'source': item.get('source', item.get('originate', '')),
                'dbSource': item.get('dbSource', ''),
                'publishTime': item.get('publishTime', ''),
                'year': item.get('year', ''),
                'keyWord': item.get('keyWord', ''),
                'summary': summary[:500] if summary else '',
                'downloadCount': item.get('downloadCount', '0'),
                'quoteCount': item.get('quoteCount', '0'),
                'tutor': item.get('tutor', ''),
                'url': f"https://kns.cnki.net/kcms2/article/abstract?v={item.get('fileName', '')}"
            }
            papers.append(paper)

            # 将标题添加到集合中
            if enable_dedup:
                add_title_to_set(title)

    return papers, duplicate_count


async def search_and_save(keyword, pages=3, db_handler=None):
    """搜索并保存到数据库"""
    if db_handler is None:
        db_handler = CNKIDatabase()
        if not db_handler.connect():
            return 0, 0

    all_papers = []
    total_duplicates = 0

    for page in range(1, pages + 1):
        print(f"\n正在搜索第 {page} 页...")
        result = await search_cnki_async(keyword, page)

        if result:
            papers, dup_count = parse_papers_enhanced(result, enable_dedup=True)
            all_papers.extend(papers)
            total_duplicates += dup_count
            print(f"第{page}页: 获取{len(papers)}篇新论文，跳过{dup_count}篇重复")
        else:
            print(f"第{page}页搜索失败")

        # 添加延迟避免请求过快
        await asyncio.sleep(1)

    # 批量保存到数据库
    if all_papers:
        saved_count = db_handler.save_papers_batch(all_papers, keyword)
        print(f"\n关键词 '{keyword}' 共保存 {saved_count} 篇新论文到数据库")
        return saved_count, total_duplicates
    else:
        print(f"\n关键词 '{keyword}' 没有新论文需要保存")
        return 0, total_duplicates


async def main(keyword):
    """主函数"""
    # 初始化数据库
    db = CNKIDatabase()
    if not db.connect():
        print("无法连接数据库，程序退出")
        return

    # 创建表
    db.create_table()

    # 加载已有标题到内存
    db.load_existing_titles()

    # 获取统计信息
    stats = db.get_statistics()
    if stats:
        print(f"数据库当前状态: 总计 {stats['total']} 条记录，{stats['unique_titles']} 篇独立论文")


    print(f"\n正在搜索关键词: {keyword}")

    # 搜索并保存
    saved_count, dup_count = await search_and_save(keyword, pages=3, db_handler=db)  #搜索爬虫函数

    # 最终统计
    final_stats = db.get_statistics()
    if final_stats:
        print(f"\n最终统计: 数据库共有 {final_stats['total']} 条记录，{final_stats['unique_titles']} 篇独立论文")

    # 关闭数据库
    db.close()


async def search_by_keyword(keyword, page=1, enable_dedup=True):
    """根据关键词搜索（供外部调用），支持去重"""
    result = await search_cnki_async(keyword, page)
    if result:
        papers, duplicate_count = parse_papers_enhanced(result, enable_dedup)
        return papers
    return []


async def search_multiple_keywords(keywords_list, pages_per_keyword=2, enable_dedup=True):
    """搜索多个关键词，全局去重并保存到数据库"""
    db = CNKIDatabase()
    if not db.connect():
        print("无法连接数据库")
        return {}

    db.create_table()
    db.load_existing_titles()

    all_results = {}
    total_saved = 0

    for keyword in keywords_list:
        print(f"\n{'=' * 60}")
        print(f"搜索关键词: {keyword}")
        print(f"{'=' * 60}")

        saved_count, dup_count = await search_and_save(keyword, pages_per_keyword, db)
        all_results[keyword] = saved_count
        total_saved += saved_count

    print(f"\n总计保存 {total_saved} 篇新论文到数据库")
    db.close()
    return all_results


if __name__ == '__main__':
    # 单关键词搜索并保存到数据库
    asyncio.run(main("机器"))

