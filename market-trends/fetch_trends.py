#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""fetch_trends.py — 부동산·주식 실검 TOP 100 (ko / en / zh) 데이터 수집·집계

무료 공개 RSS/HTML만 사용한다(유료 API 키·로그인 0):
  · Google Trends Daily Search RSS  (geo=KR / US / HK / TW)
  · Google News RSS (top / business / 부동산·주식 검색 when:1d)  ko·en·zh-HK·zh-TW
  · Baidu 实时热搜 (top.baidu.com/board?tab=realtime)  — zh
  · BBC Business RSS  — en

하는 일
  1. 언어별 소스에서 키워드 후보와 원점수(raw)를 모은다.
     - Google Trends : 제목 1건 = 키워드 1건, 원점수 = approx_traffic
     - Baidu 热搜     : word 1건 = 키워드 1건, 원점수 = hotScore
     - Google News / BBC : 헤드라인에서 언어별 규칙으로 용어를 뽑아(키워드 사전 +
       빈도·최신성 가중) 원점수 누적
  2. 소스별로 max=1 로 정규화한 뒤 소스 가중치(언어별 합 100)를 곱해 더한다.
  3. 1위 키워드를 10,000점으로 환산(10,000점 만점)하고, 직전 스냅샷 대비
     점수 상승폭(delta)을 붙인다.
  4. 키워드마다 카테고리(realestate/stock/general), 가장 크게 기여한 소스,
     소스별 비중(share)을 붙여 data/{ko,en,zh}.json + data/meta.json 으로 저장.

사용
  python3 fetch_trends.py --out data
  python3 fetch_trends.py --out data --quiet
"""

from __future__ import annotations

import argparse
import json
import os
import math
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/124.0 Safari/537.36 MonoCraftTrends/1.0")
KST = timezone(timedelta(hours=9))
REFRESH_MINUTES = 1440  # 매일 13:00 하루 1회 (scheduled-action ⚡-실검-top-100)
HTTP_TIMEOUT = 15.0
HTTP_TRIES = 2

# ─────────────────────────────────────────────────────────────────────────────
# 1. 언어별 소스 정의 (weight 합 = 100)
# ─────────────────────────────────────────────────────────────────────────────

def _gnews(lang_code: str, gl: str, hl: str, ceid: str) -> str:
    return (f"https://news.google.com/rss?hl={hl}&gl={gl}&ceid={ceid}")


def _gbiz(hl: str, gl: str, ceid: str) -> str:
    return (f"https://news.google.com/rss/headlines/section/topic/BUSINESS"
            f"?hl={hl}&gl={gl}&ceid={ceid}")


def _gsearch(q: str, hl: str, gl: str, ceid: str) -> str:
    return (f"https://news.google.com/rss/search?q={urllib.parse.quote(q)}"
            f"&hl={hl}&gl={gl}&ceid={ceid}")


FEEDS = {
    "ko": [
        {"id": "gtrends_kr", "name": "Google Trends KR", "short": "Trends KR",
         "kind": "gtrends", "topic": "general", "weight": 22,
         "url": "https://trends.google.com/trending/rss?geo=KR"},
        {"id": "gnews_kr_top", "name": "Google News KR 톱스토리", "short": "News KR",
         "kind": "gnews", "topic": "general", "weight": 12,
         "url": _gnews("ko", "KR", "ko", "KR:ko")},
        {"id": "gnews_kr_biz", "name": "Google News KR 경제", "short": "News KR 경제",
         "kind": "gnews", "topic": "general", "weight": 10,
         "url": _gbiz("ko", "KR", "KR:ko")},
        {"id": "gnews_kr_re", "name": "Google News KR 부동산", "short": "News KR 부동산",
         "kind": "gnews", "topic": "realestate", "weight": 18,
         "url": _gsearch("부동산 when:1d", "ko", "KR", "KR:ko")},
        {"id": "gnews_kr_stock", "name": "Google News KR 주식·증시", "short": "News KR 주식",
         "kind": "gnews", "topic": "stock", "weight": 18,
         "url": _gsearch("주식 OR 코스피 OR 코스닥 when:1d", "ko", "KR", "KR:ko")},
        {"id": "yna_economy", "name": "연합뉴스 경제 RSS", "short": "연합뉴스 경제",
         "kind": "gnews", "topic": "general", "weight": 14,
         "url": "https://www.yna.co.kr/rss/economy.xml"},
        {"id": "mk_economy", "name": "매일경제 경제 RSS", "short": "매경 경제",
         "kind": "gnews", "topic": "general", "weight": 6,
         "url": "https://www.mk.co.kr/rss/30100041/"},
    ],
    "en": [
        {"id": "gtrends_us", "name": "Google Trends US", "short": "Trends US",
         "kind": "gtrends", "topic": "general", "weight": 18,
         "url": "https://trends.google.com/trending/rss?geo=US"},
        {"id": "gnews_us_top", "name": "Google News US Top stories", "short": "News US",
         "kind": "gnews", "topic": "general", "weight": 9,
         "url": _gnews("en", "US", "en-US", "US:en")},
        {"id": "gnews_us_biz", "name": "Google News US Business", "short": "News US Business",
         "kind": "gnews", "topic": "general", "weight": 9,
         "url": _gbiz("en-US", "US", "US:en")},
        {"id": "gnews_us_re", "name": "Google News US real estate", "short": "News US 부동산",
         "kind": "gnews", "topic": "realestate", "weight": 14,
         "url": _gsearch("real estate OR housing market OR mortgage when:1d", "en-US", "US", "US:en")},
        {"id": "gnews_us_stock", "name": "Google News US stocks", "short": "News US 주식",
         "kind": "gnews", "topic": "stock", "weight": 14,
         "url": _gsearch("stock market OR stocks OR earnings when:1d", "en-US", "US", "US:en")},
        {"id": "bbc_business", "name": "BBC Business RSS", "short": "BBC Business",
         "kind": "gnews", "topic": "general", "weight": 7,
         "url": "https://feeds.bbci.co.uk/news/business/rss.xml"},
        {"id": "cnbc_finance", "name": "CNBC Finance RSS", "short": "CNBC Finance",
         "kind": "gnews", "topic": "general", "weight": 7,
         "url": "https://www.cnbc.com/id/10000664/device/rss/rss.html"},
        {"id": "cnbc_business", "name": "CNBC Business RSS", "short": "CNBC Business",
         "kind": "gnews", "topic": "general", "weight": 5,
         "url": "https://www.cnbc.com/id/10001147/device/rss/rss.html"},
        {"id": "cnbc_realestate", "name": "CNBC Real Estate RSS", "short": "CNBC 부동산",
         "kind": "gnews", "topic": "realestate", "weight": 7,
         "url": "https://www.cnbc.com/id/10000115/device/rss/rss.html"},
        {"id": "cnbc_economy", "name": "CNBC Economy RSS", "short": "CNBC Economy",
         "kind": "gnews", "topic": "general", "weight": 5,
         "url": "https://www.cnbc.com/id/20910258/device/rss/rss.html"},
        {"id": "mw_topstories", "name": "MarketWatch Top Stories RSS", "short": "MarketWatch",
         "kind": "gnews", "topic": "general", "weight": 5,
         "url": "https://feeds.content.dowjones.io/public/rss/mw_topstories"},
    ],
    "zh": [
        {"id": "baidu", "name": "百度热搜 (Baidu 实时)", "short": "百度热搜",
         "kind": "baidu", "topic": "general", "weight": 26,
         "url": "https://top.baidu.com/board?tab=realtime"},
        {"id": "gtrends_hk", "name": "Google Trends HK", "short": "Trends HK",
         "kind": "gtrends", "topic": "general", "weight": 8,
         "url": "https://trends.google.com/trending/rss?geo=HK"},
        {"id": "gtrends_tw", "name": "Google Trends TW", "short": "Trends TW",
         "kind": "gtrends", "topic": "general", "weight": 8,
         "url": "https://trends.google.com/trending/rss?geo=TW"},
        {"id": "gnews_hk_top", "name": "Google 新聞 HK 焦點", "short": "News HK",
         "kind": "gnews", "topic": "general", "weight": 6,
         "url": _gnews("zh", "HK", "zh-HK", "HK:zh-Hant")},
        {"id": "gnews_tw_top", "name": "Google 新聞 TW 焦點", "short": "News TW",
         "kind": "gnews", "topic": "general", "weight": 6,
         "url": _gnews("zh", "TW", "zh-TW", "TW:zh-Hant")},
        {"id": "gnews_hk_biz", "name": "Google 新聞 HK 財經", "short": "News HK 財經",
         "kind": "gnews", "topic": "general", "weight": 5,
         "url": _gbiz("zh-HK", "HK", "HK:zh-Hant")},
        {"id": "gnews_tw_biz", "name": "Google 新聞 TW 財經", "short": "News TW 財經",
         "kind": "gnews", "topic": "general", "weight": 5,
         "url": _gbiz("zh-TW", "TW", "TW:zh-Hant")},
        {"id": "gnews_tw_re", "name": "Google 新聞 TW 房地產", "short": "News TW 房產",
         "kind": "gnews", "topic": "realestate", "weight": 10,
         "url": _gsearch("房地產 OR 樓市 OR 房價 when:1d", "zh-TW", "TW", "TW:zh-Hant")},
        {"id": "gnews_hk_re", "name": "Google 新聞 HK 樓市", "short": "News HK 房產",
         "kind": "gnews", "topic": "realestate", "weight": 8,
         "url": _gsearch("樓市 OR 房價 OR 房地產 when:1d", "zh-HK", "HK", "HK:zh-Hant")},
        {"id": "gnews_tw_stock", "name": "Google 新聞 TW 股票", "short": "News TW 股票",
         "kind": "gnews", "topic": "stock", "weight": 9,
         "url": _gsearch("股票 OR 股市 OR 台股 when:1d", "zh-TW", "TW", "TW:zh-Hant")},
        {"id": "gnews_hk_stock", "name": "Google 新聞 HK 股票", "short": "News HK 股票",
         "kind": "gnews", "topic": "stock", "weight": 9,
         "url": _gsearch("股票 OR 股市 OR 港股 when:1d", "zh-HK", "HK", "HK:zh-Hant")},
    ],
}

LABELS = {"ko": "한국어", "en": "English", "zh": "中文"}

MISSING_SOURCES = {
    "ko": [
        {"name": "네이버 실시간 검색어", "reason": "공개 API 없음(로그인·비공식 수집 필요) — 넣지 않음"},
        {"name": "네이트 실시간 검색어", "reason": "공개 API·RSS 없음"},
        {"name": "줌(ZUM) 실검", "reason": "공개 API 없음"},
        {"name": "X(트위터) 트렌드", "reason": "공개 트렌드 API 없음(유료 X API·로그인 필요)"},
        {"name": "YouTube 인기 피드", "reason": "비로그인 요청에 400/빈 홈 피드로 응답(2026-12 확인) — 제외"},
    ],
    "en": [
        {"name": "X (Twitter) trends", "reason": "no free public trends API (paid/login required)"},
        {"name": "YouTube popular feed", "reason": "returned HTTP 400 / empty home feed for logged-out requests (checked 2026-12)"},
    ],
    "zh": [
        {"name": "Google Trends 中国大陆 (geo=CN)", "reason": "中国大陆可能无法访问 — 改用香港(HK)·台湾(TW)"},
        {"name": "微博热搜 (Weibo)", "reason": "公开 API 403 Forbidden — 未采用"},
        {"name": "知乎热榜 (Zhihu)", "reason": "公开 API 401 需要登录"},
        {"name": "百度贴吧/抖音热榜", "reason": "无公开 API"},
        {"name": "X (Twitter) trends", "reason": "no free public trends API (paid/login required)"},
        {"name": "YouTube popular feed", "reason": "returned HTTP 400 / empty home feed for logged-out requests (checked 2026-12)"},
    ],
}

# 3) 일반(뉴스·이슈) 키워드 사전 — 카테고리 분류에는 쓰지 않고, 후보 인식에 only 사용.
GENERAL = {
    "ko": """
트럼프 해리스 바이든 시진핑 푸틴 젤렌스키 네타냐후 김정은 이재명 윤석열 한동훈 머스크 젠슨 황
팀 쿡 워런 버핏 버핏 파월 백악관 국무부 재무부 상무부 의회 상원 하원 대법원 연방대법원 국방부
외교부 산업통상자원부 기획재정부 금융위원회 금융감독원 공정거래위원회 국세청 관세청 한국거래소
헌법재판소 중앙선거관리위원회 검찰 경찰 대통령실 국무총리 국민의힘 더불어민주당 조국혁신당
개혁신당 우크라이나 러시아 이스라엘 이란 가자지구 대만 홍콩 일본 중국 미국 독일 프랑스 영국
인도 베트남 사우디 NATO 유럽연합 G7 G20 IMF 세계은행 OECD WTO OPEC 유엔 WHO 올림픽 월드컵
KBO 손흥민 이정후 김하성 류현진 오타니 메시 호날두 BTS 블랙핑크 임영웅 오은영 유재석 아이유
하이브 넷플릭스 유튜브 틱톡 인스타그램 페이스북 텔레그램 디즈니 마블 배우 가수 아이돌
콘서트 월드투어 시상식 아카데미 빌보드 컴백 데뷔 결혼 이혼 논란 고소 소송 구속 체포 재판 판결
선고 탄핵 계엄 특검 영장 압수수색 수사 기소 무죄 유죄 집행유예 파업 시위 집회 개헌 총선 대선
지방선거 여론조사 지지율 후보 장관 의원 기상청 폭설 한파 대설주의보 태풍 장마 폭우 홍수 산불
지진 화재 폭발 사망 실종 구조 소방 병원 의료 전공의 환자 독감 코로나19 방역 감염 확진 비만
다이어트 여행 항공 대한항공 아시아나 공항 유가 휘발유 전기차 자율주행 로봇 스마트폰 아이폰
갤럭시 노트북 윈도우 챗GPT 오픈AI 클로드 제미나이 생성형 게임 넥슨 엔씨 크래프톤 넷마블
닌텐도 GTA 전기요금 통신비 유튜버 숏폼 쇼핑 블랙프라이데이 할인 택배 한전 난방비 KTX
고속도로 운전면허 금값 금시세 희토류 감원 구조조정 채용 공무원 교사 교육 대학 입시 수능 학원
등록금 장학금 변호사 회계사 세무사 감정평가사 법무사 변리사
""".split(),
    "en": """
trump, biden, harris, xi jinping, putin, zelensky, netanyahu, kim jong un, musk, elon musk,
jensen huang, tim cook, warren buffett, buffett, powell, white house, congress, senate,
supreme court, pentagon, state department, commerce department, fbi, cia, cdc, fda, nasa,
ukraine, israel, iran, gaza, taiwan, hong kong, japan, china, chinese, russia, india, korea,
south korea, europe, germany, france, britain, canada, mexico, venezuela, saudi arabia, nato,
european union, g7, g20, imf, world bank, oecd, wto, opec, united nations, who, olympics,
world cup, nfl, nba, mlb, super bowl, taylor swift, bts, blackpink, netflix, youtube, tiktok,
instagram, facebook, whatsapp, telegram, disney, marvel, avengers, star wars, grammys, oscars,
emmy, billboard, chatgpt, openai, claude, anthropic, gemini, spacex, starlink, xai, grok,
sam altman, iphone, android, windows, measles, flu, covid, fentanyl, epstein, epstein files,
hurricane, storm, earthquake, wildfire, flooding, snowstorm, winter storm, heatwave, blizzard,
shooting, explosion, plane crash, crash, arrest, trial, verdict, sentenced, convicted, guilty,
lawsuit, plea, indictment, probe, investigation, election, midterms, poll, approval rating,
cabinet, trade war, trade deal, ceasefire, peace deal, immigration, deportation, border,
shutdown, government shutdown, debt ceiling, layoffs, strike, union, protest, box office,
christmas, thanksgiving, black friday, cyber monday, new year, valentine, halloween
""",
    "zh": """
特朗普 川普 拜登 賀錦麗 哈里斯 習近平 普京 澤連斯基 泽连斯基 納坦雅胡 内塔尼亚胡 金正恩
馬斯克 马斯克 黃仁勳 黄仁勋 庫克 库克 巴菲特 白宮 白宫 國會 国会 參議院 参议院 眾議院 众议院
最高法院 五角大廈 五角大楼 國務院 国务院 商務部 商务部 財政部 财政部 國防部 国防部
烏克蘭 乌克兰 俄羅斯 俄罗斯 以色列 伊朗 加沙 敘利亞 叙利亚 台灣 台湾 香港 日本 中國 中国
美國 美国 韓國 韩国 印度 越南 德國 德国 法國 法国 英國 英国 加拿大 墨西哥 歐盟 欧盟 北約 北约
IMF 世界銀行 世界银行 OECD WTO OPEC 聯合國 联合国 世衛 世卫 奧運 奥运 世界盃 世界杯 英超
NBA MLB 大谷翔平 泰勒絲 碧昂絲 BTS BLACKPINK 周杰倫 劉德華 張學友 木村拓哉 網飛 奈飛 YouTube
TikTok Instagram Facebook WhatsApp Telegram 迪士尼 漫威 復仇者聯盟 奧斯卡 葛萊美 告示牌
ChatGPT OpenAI 克勞德 Claude Gemini SpaceX Starlink 星鏈 星链 馬雲 马云 雷軍 雷军 余承東
任正非 三星電子 現代汽車 鴻海 富士康 聯發科 台達電 大立光 廣達 緯創 技嘉 和碩 麻疹 流感
新冠疫情 芬太尼 愛潑斯坦 爱泼斯坦 艾普斯坦 颱風 台风 地震 寒流 暴風雪 暴风雪 洪水 山火 野火
槍擊 枪击 爆炸 墜機 坠机 空難 空难 逮捕 審判 审判 判決 判决 起訴 起诉 無罪 无罪 有罪 訴訟
诉讼 調查 调查 選舉 选举 大選 大选 民調 民调 支持率 貿易戰 贸易战 貿易協議 贸易协议 停火
和平協議 移民 驅逐 邊境 边境 政府關門 政府关门 債務上限 债务上限 罷工 罢工 抗議 抗议 示威
春節 春节 國慶 国庆 高考 考研 公務員 公务员
""".split(),
}

# 공통: 두 카테고리 어디에도 해당하지 않으면 general.
DICT = {
    "ko": {
        "realestate": """
아파트 전세 월세 전월세 재건축 재개발 리모델링 분양 분양가 청약 입주 집값 부동산 주택 주택시장
매매 매매가 전셋값 월셋값 전세대출 전세사기 전세보증금 전세금 전세자금 주담대 주택담보대출 대출
대출금리 기준금리 금리 임대 임대차 임대인 임차인 세입자 집주인 공시지가 공시가격 취득세 양도세
양도소득세 종부세 종합부동산세 재산세 보유세 경매 공매 오피스텔 상가 빌라 아파트값 원룸 투룸
신축 구축 미분양 공급 주택공급 분양권 입주권 모델하우스 견본주택 청약통장 특별공급 일반공급
규제지역 투기지역 조정대상지역 조정지역 투기과열지구 토지 땅값 용적률 건폐율 용도지역 평형 평수
건설사 시공사 재건축조합 재개발조합 안전진단 정비사업 상한제 분양가상한제 대출규제 LTV DSR
스트레스DSR 모기지 주거 주거비 임대료 보증금 반전세 깡통전세 집값 집세 주택가격 부동산시장
아파트시세 시세 호가 급매 급매물 매물 매수자 매도자 거래량 거래절벽 청약시장 분양시장 입주물량
재건축단지 재개발구역 정비구역 사업시행 착공 준공 건설 건설주 주택사업 도시재생 뉴타운 택지
택지개발 개발호재 교통호재 GTX 광역급행철도 재초환 임대사업자 등록임대 장기임대 보증부월세
전세권 확정일자 전입신고 전세자금대출 버팀목 HUG LH 주택임대차보호법 임대차보호법 계약갱신청구권
전월세상한제 상가시장 상가임대 오피스 지식산업센터 물류센터 데이터센터 부동산PF 브릿지론
프로젝트파이낸싱 워크아웃 부실채권 NPL 청년주택 공공주택 뉴홈 사전청약 도심공공주택 부동산대책
주택대책 다주택자 다주택 무주택자 실거주 실거주의무 거주요건 토지거래허가구역 토허제
재개발분담금 분담금 공사비 재건축공사비 주택연금 주택청약 청약제도 주택수 주택수별 1주택자
2주택자 3주택자 세금 중과세 양도세중과 종부세중과 주택가격상승 아파트가격 월세가격 전세가
""".split(),
        "stock": """
코스피 코스닥 주가 주식 주식시장 증시 증권 증권사 배당 배당금 배당수익률 배당주 반도체 ETF
레버리지 인버스 실적 실적발표 상장 상장사 IPO 공모주 공모가 상장일 외국인 기관 개인투자자
순매수 순매도 매수 매도 매매 종목 시가총액 시총 PER PBR ROE 영업이익 순이익 매출 매출액
실적부진 어닝서프라이즈 어닝쇼크 배당락 액면분할 무상증자 유상증자 전환사채 신주발행 공매도
대주주 지분 지분율 경영권 인수합병 M&A 삼성전자 SK하이닉스 DB하이텍 한미반도체 현대차 기아
현대모비스 LG에너지솔루션 LG화학 삼성SDI 삼성바이오로직스 셀트리온 NAVER 네이버 카카오
두산에너빌리티 한화에어로스페이스 HD현대중공업 HD한국조선해양 삼성중공업 한화오션 현대건설
삼성물산 현대중공업 KB금융 신한지주 하나금융지주 우리금융지주 메리츠금융지주 삼성생명 삼성화재
LG전자 SK텔레콤 KT LG유플러스 포스코 POSCO 포스코홀딩스 한국전력 SK이노베이션 S-Oil GS
롯데케미칼 CJ 농심 오리온 삼양식품 아모레퍼시픽 LG생활건강 유한양행 한미약품 녹십자 HLB
알테오젠 에코프로 에코프로비엠 포스코퓨처엠 엔켐 로봇 로봇주 휴머노이드 2차전지 배터리 양극재
음극재 분리막 바이오 제약 조선 방산 원전 전력 전력망 송전망 AI 인공지능 반도체주 코스피지수
코스피200 KOSPI KOSDAQ 나스닥 S&P500 다우존스 다우지수 월가 뉴욕증시 미국증시 일본증시
닛케이 상하이종합 항셍 홍콩증시 중국증시 유럽증시 환율 원달러 달러 원화 엔화 국채 채권
금리인하 금리인상 빅컷 베이비스텝 연준 금융통화위원회 한은 한국은행 파월 물가 소비자물가 CPI
PCE 고용지표 실업률 경상수지 무역수지 수출 수입 관세 상호관세 트럼프관세 반도체관세 연기금
국민연금 주주환원 자사주 자사주매입 자사주소각 기관투자자 외국인투자자 커버드콜 TDF ISA
연금저축 퇴직연금 IRP 미국주식 해외주식 서학개미 동학개미 개미 빚투 비트코인 코인 암호화폐
상한가 하한가 급등주 급락주 테마주 대장주 대형주 중소형주 코넥스 배당락일 실적시즌 어닝
주주총회 주총 이사회 유상감자 감자 합병 분할 스팩 스팩주 우선주 보통주 신주인수권 워런트
국채금리 회사채 신용등급 신용평가 공모청약 일반청약 기관배정 의무보유확약 유통물량 보호예수
락업 시총순위 거래대금 회전율 투자심리 수급 매수세 매도세 차익실현 손절 반대매매 신용융자
미수금 공매도잔고 대차잔고 빚투성향 증시전망 시장전망 주가전망 목표주가 투자의견 보고서
리포트 컨센서스 실적전망 ETF순자산 상장지수펀드 채권형 주식형 혼합형 MMF CMA RP
국고채 회사채 지방채 특수채 국채선물 채권금리 국채금리 콜금리 예금금리 정기예금 파킹통장 발행어음
기업어음 CP 어음 리포 콜론 상장폐지 관리종목 투자경고 지정 유예 증권가 자산운용 금융투자 공모펀드 사모펀드
펀드매니저 뮤추얼펀드 우리금융 부산은행 기업은행 국민은행 신한은행 하나은행 농협은행 카카오뱅크 토스뱅크 케이뱅크
일본은행 BOJ 연준 FOMC 금통위
""".split(),
    },
    "en": {
        "realestate": """
housing, home, homes, house, houses, house prices, home prices, home sales, existing home sales,
new home sales, mortgage, mortgages, mortgage rates, mortgage rate, rent, rents, rental, renter,
renters, landlord, landlords, tenant, tenants, real estate, property, properties, apartment,
apartments, condo, condos, co-op, co-ops, commercial real estate, foreclosure, foreclosures, reit,
reits, construction, homebuilder, homebuilders, housing market, housing shortage, housing supply,
zoning, eviction, evictions, refinance, refinancing, heloc, home equity, down payment, inventory,
listings, listing, new build, affordable housing, mortgage-backed securities, fannie mae,
freddie mac, fha, va loan, hoa, homeowners association, appraisal, appraisals, deed, title insurance,
closing costs, starter home, starter homes, housing crash, housing boom, housing bubble,
housing affordability, realtor, realtors, broker, brokers, rental market, rental prices, lease,
leases, leasing, sublease, vacancy, relocation, short sale, distressed property, land, lot,
subdivision, developer, developers, building permit, permit, permits, low-income housing,
section 8, public housing, housing starts, building permits, construction spending, rental vacancy,
homeownership, homeowner, homeowners, house prices, home value, home values, home equity,
property tax, property taxes, escrow, walk-in closet, square feet, square foot, price per square,
housing costs, rent prices, renters rights, eviction moratorium, rent control, zoning law
""",
        "stock": """
stock, stocks, share, shares, shareholder, shareholders, equity, equities, stock market, wall street,
earnings, earnings call, earnings season, revenue, revenues, profit, profits, guidance, dividend,
dividends, dividend yield, ipo, ipos, etf, etfs, fund, funds, mutual fund, index, indexes, nasdaq,
dow, dow jones, s&p, s&p 500, treasury, treasuries, bond, bonds, yield, yields, bond market,
rate cut, rate hike, interest rates, federal reserve, fed, powell, fomc, inflation, cpi, pce,
jobs report, payrolls, unemployment, gdp, recession, nvidia, tesla, apple, microsoft, google,
alphabet, amazon, meta, facebook, bitcoin, crypto, cryptocurrency, semiconductor, semiconductors,
chip, chips, broadcom, amd, intel, tsmc, taiwan semiconductor, palantir, openai, artificial intelligence,
ai stock, ai stocks, ai bubble, valuation, valuations, price target, upgrade, downgrade, buyback,
buybacks, short selling, short seller, hedge fund, hedge funds, investor, investors, trading, trader,
traders, portfolio, portfolios, brokerage, market cap, bull market, bear market, correction, rally,
selloff, sell-off, record high, all-time high, merger, acquisition, acquisitions, takeover, stake,
market share, quarterly results, quarterly earnings, revenue growth, profit growth, stock split,
reverse split, spinoff, spin-off, private equity, venture capital, funding round, crypto market,
bitcoin price, ether, ethereum, gold price, oil price, crude oil, brent, dollar index, treasury yields,
10-year yield, bank, banks, banking, jpmorgan, goldman sachs, morgan stanley, wells fargo, citigroup,
berkshire hathaway, buffett, magnificent seven, big tech, tech stocks, tech sector, financials,
energy sector, healthcare sector, retail sales, housing stocks, reit stocks, interest rate, inflation data,
jobs data, fed meeting, rate decision, earnings report, earnings results, quarterly revenue,
market rally, stock rally, stock futures, futures, premarket, after hours, closing bell, s&p 500 index,
dow jones industrial average, nasdaq composite, russell 2000, vix, volatility, bond yields,
mortgage-backed, credit rating, junk bond, corporate bonds, yield curve, inverted yield curve
""",
    },
    "zh": {
        "realestate": """
房地产 房地產 楼市 樓市 房价 房價 楼价 樓價 房贷 房貸 按揭 利率 降息 加息 降准 降準 公积金 公積金
租房 租金 房租 二手房 新房 开发商 開發商 限购 限購 限贷 限貸 学区房 學區房 物业 物業 住房
住宅 房产 房產 地产 地產 楼盘 樓盤 商品房 保障房 房产税 房產稅 契税 契稅 首付 贷款 貸款 还款
還款 挂牌 掛牌 成交 土地 土地出让 土地出讓 拍卖 拍賣 流拍 土拍 城中村 旧改 舊改 拆迁 拆遷
征收 徵收 房东 房東 租客 租赁 租賃 公寓 商铺 商鋪 写字楼 寫字樓 业主 業主 睇樓 買樓 賣樓
上車盤 居屋 公屋 私樓 樓花 新盤 二手樓 一手樓 豪宅 屋苑 地產商 地產股 樓價指數 房價指數
房市 樓市調控 房地產市場 房地產開發 房企 碧桂園 萬科 恒大 恆大 融創 龍湖 保利 中海
二手房價 新房價格 租金回報 租金回報率 按揭利率 房貸利率 房貸政策 首套房 二套房 限價房
共有產權房 租購併舉 舊樓重建 市區重建 強拍 釘子戶 拆遷戶 預售 預售樓花 爛尾樓 保交樓
樓市政策 房產政策 購房 購房者 買房 賣房 看房 樓盤開售 開盤 加推 認購 認籌 搖號 公攤
容積率 綠化率 車位 學區 地王 地價 土地市場 土地拍賣
樓價 樓按 樓按 樓盤 新盤 二手 二手樓 二手樓價 租務 置業 買樓 賣樓 睇樓 上車盤 上車 發展商 發展局
土地供應 賣地 招標 補地價 地契 新界 九龍 港島 納米樓 綠置居 白居二 洋房 村屋 商廈 舖位 工廈
樓花 撻訂 取消交易 成交量 樓價指數 租金回報 呎價 呎租 實用面積 建築面積 按保 按揭保險 壓力測試
供樓 供款 租約 地產代理 中原地產 美聯 利嘉閣 香港置業 房協 市建局 強拍 收購 重建 舊樓 唐樓
公屋輪候 房屋局 房屋署 房委會 綠表 白表 辣招 印花稅 從價印花稅 買家印花稅 額外印花稅
房地產市場 房地產開發 房地產稅 房產稅 購房者 購房補貼 購房資格 認房不認貸 存量房貸 首套房
二套房 限售 期房 現房 新房價格 二手房價 樓面價 底價 溢價 溢價率 棚改 保租房 長租公寓 租賃住房
碧桂園 萬科 恆大 融創 龍湖 保利 招商蛇口 華潤置地 綠城 旭輝 遠洋 金地 龍光 世茂 佳兆業 富力
雅居樂 陽光城 泰禾 華夏幸福 公攤面積 得房率 裝修 精裝 毛坯 現樓 準現樓 示範單位
""".split(),
        "stock": """
股票 股市 a股 A股 港股 美股 基金 etf ETF 央行 降准 降準 降息 加息 证监会 證監會 半导体 半導體
芯片 晶片 财报 財報 財報季 分红 分紅 回购 回購 市值 牛市 熊市 涨停 漲停 跌停 沪指 滬指 深成指
恒指 恆指 恒生指数 恆生指數 标普500 標普500 纳斯达克 納斯達克 道指 道瓊斯 上证指数 上證指數
创业板 創業板 科创板 科創板 北交所 新股 ipo IPO 上市 招股 打新 破發 破发 券商 證券 证券 银行
銀行 保险 保險 主力 北向资金 北向資金 南向资金 南向資金 港股通 沪深港通 滬深港通 债券 債券 国债
國債 收益率 美联储 美聯儲 鲍威尔 鮑威爾 通胀 通脹 cpi CPI 就业 就業 非農 非农 关税 關稅 贸易
貿易 汇率 匯率 人民币 人民幣 美元 英伟达 輝達 台积电 台積電 特斯拉 苹果 蘋果 微软 微軟 谷歌
亚马逊 亞馬遜 头寸 持仓 持倉 散户 散戶 機構 机构 外资 外資 熱錢 热钱 個股 个股 藍籌 蓝筹
白馬股 白马股 概念股 題材股 题材股 妖股 龍頭股 龙头股 權重股 权重股 科技股 金融股 地產股 地产股
銀行股 银行股 券商股 保險股 保险股 白酒股 醫藥股 医药股 新能源股 次新股 創業板指 科創50
上證50 滬深300 沪深300 中證500 恆生科技 恒生科技 納指 纳指 標普 标普 道瓊 道琼斯 富時 富时
做空 做多 空頭 空头 多頭 多头 漲幅 跌幅 漲跌 大漲 大跌 暴漲 暴跌 反彈 反弹 回調 回调
財報預告 业绩 業績 營收 营收 淨利 净利 利潤 利润 估值 市盈率 本益比 目標價 目标价 評級 评级
增持 減持 减持 質押 质押 解禁 定增 配股 可轉債 可转债 分拆 併購 并购 重組 重组 借殼 借壳
國安基金 勞退基金 退撫基金 三大法人 自營商 投信 融資 融券 當沖 零股 殖利率 本益比 EPS 法說會
毛利率 營益率 稅後淨利 創新高 歷史新高 權值股 電子股 傳產股 航運股 生技股 台指期 台股期貨 恒生指數 國企指數
港股通 北水 南向資金 拆息 HIBOR 港元 樓花 撻訂
""".split(),
    },
}

# ─────────────────────────────────────────────────────────────────────────────
# 2. HTTP & 파서
# ─────────────────────────────────────────────────────────────────────────────

def http_get(url: str, timeout: float = 15.0, accept_lang: str | None = None, tries: int = 2) -> bytes:
    timeout = timeout if timeout else HTTP_TIMEOUT
    tries = tries or HTTP_TRIES
    last = None
    for attempt in range(tries):
        try:
            headers = {
                "User-Agent": UA,
                "Accept": "application/rss+xml, application/xml, text/xml, text/html;q=0.9, */*;q=0.5",
                "Accept-Encoding": "identity",
            }
            if accept_lang:
                headers["Accept-Language"] = accept_lang
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                if resp.status != 200:
                    raise urllib.error.HTTPError(url, resp.status, "non-200", resp.headers, None)
                return resp.read(3_000_000)
        except Exception as exc:  # noqa: BLE001
            last = exc
            if attempt + 1 < tries:
                time.sleep(0.8)
    raise last  # type: ignore[misc]


def _strip_suffix(title: str, source: str) -> str:
    t = (title or "").strip()
    if source and t.endswith(" - " + source):
        t = t[: -(len(source) + 3)].strip()
    return t


def parse_gnews(raw: bytes, now: datetime) -> list[dict]:
    root = ET.fromstring(raw)
    out = []
    for it in root.findall("./channel/item"):
        title = _strip_suffix(it.findtext("title") or "", (it.findtext("source") or "").strip())
        title = re.sub(r"\s+", " ", title).strip()
        if not title:
            continue
        pub = it.findtext("pubDate") or ""
        age_h = 24.0
        try:
            dt = parsedate_to_datetime(pub)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            age_h = max(0.0, (now - dt).total_seconds() / 3600.0)
        except Exception:  # noqa: BLE001
            pass
        w = 1.0 if age_h <= 4 else 0.85 if age_h <= 12 else 0.7 if age_h <= 24 else 0.5
        out.append({"title": title, "weight": w})
    return out


def parse_gtrends(raw: bytes) -> list[dict]:
    root = ET.fromstring(raw)
    ns = {"ht": "https://trends.google.com/trending/rss"}
    out = []
    for it in root.findall("./channel/item"):
        title = re.sub(r"\s+", " ", (it.findtext("title") or "")).strip()
        if not title:
            continue
        traffic = (it.findtext("ht:approx_traffic", namespaces=ns) or "").strip()
        val = 100.0
        m = re.search(r"([\d.,]+)\s*([KkMm]?)", traffic.replace(",", ""))
        if m:
            try:
                num = float(m.group(1))
            except ValueError:
                num = 100.0
            unit = m.group(2).upper()
            if unit == "K":
                num *= 1_000
            elif unit == "M":
                num *= 1_000_000
            val = max(num, 1.0)
        out.append({"title": title, "raw": val})
    return out


def parse_baidu(raw: bytes) -> list[dict]:
    html = raw.decode("utf-8", "ignore")
    out = []
    seen = set()
    for m in re.finditer(r"<!--s-data:(.*?)-->", html, re.S):
        try:
            j = json.loads(m.group(1))
        except Exception:  # noqa: BLE001
            continue
        cards = (j.get("data") or {}).get("cards") or []
        for card in cards:
            items = list(card.get("content") or []) + list(card.get("topContent") or [])
            for it in items:
                word = re.sub(r"\s+", " ", str(it.get("word") or "")).strip()
                if not word or word in seen:
                    continue
                try:
                    score = float(str(it.get("hotScore") or "0").replace(",", ""))
                except ValueError:
                    score = 0.0
                if score <= 0:
                    continue
                seen.add(word)
                out.append({"title": word, "raw": score, "url": it.get("rawUrl") or it.get("url") or ""})
    return out


# ─────────────────────────────────────────────────────────────────────────────
# 3. 언어별 용어 추출 (키워드 사전 + 헤드라인 빈도)
# ─────────────────────────────────────────────────────────────────────────────

KO_PARTICLES = sorted("""
으로서 으로써 에서는 에서도 에서만 에게서 한테서 까지는 부터는 이라고는 이라서 라서 라며 이라며
라고 이라고 라는 이라는 이란 란 이랑 랑 와는 과는 까지 부터 보다 처럼 같이 조차 마저 밖에 대로
뿐 은 는 이 가 을 를 의 에 에서 로 으로 와 과 께 한테 에게 이여 시여 이나 나 라도
이라도 이지만 지만 인데 인지 이며 이고 이라 라 도 만 들
""".split(), key=len, reverse=True)

KO_VERB_END = (
    "하다", "했다", "한다", "된다", "됐다", "이다", "아니다", "있다", "없다", "않다", "같다",
    "한", "된", "할", "될", "하는", "되는", "하여", "되어", "해서", "하면서", "되면서",
    "지만", "는데", "으며", "이며", "이라", "라는", "이라고", "라고", "위해", "통해", "대해",
    "관해", "의해", "따라", "인해", "보다", "같이", "처럼", "에도", "에서도", "까지", "부터",
    "았다", "었다", "였다", "겠다", "겠다는", "습니", "니다", "세요", "어요", "아요", "지요",
    "네요", "군요", "는지", "던지", "도록", "기로", "기에", "길래", "더니", "더라", "으며",
    "인지", "일까", "할까", "까지는", "에서", "으로", "에게", "한테",
)

KO_SKIP_SUFFIX = (
    "했다", "한다", "된다", "됐다", "이다", "아니다", "있다", "없다", "보인다", "나타났다",
    "밝혔다", "전했다", "말했다", "발표했다", "설명했다", "지적했다", "강조했다", "주장했다",
    "요구했다", "촉구했다", "예상된다", "전망된다", "알려졌다", "확인됐다", "결정됐다",
    "추진한다", "시작했다", "마쳤다", "돌파했다", "기록했다", "올랐다", "내렸다", "떨어졌다",
    "뛰었다", "늘었다", "줄었다", "섰다", "마감했다", "출범했다", "열렸다", "열고", "하고",
    "한다는", "했다는", "된다는", "하겠다", "하겠다는", "받았다", "당했다", "나섰다", "이어졌다",
    "예정이다", "예정", "계획이다", "가능성이", "가능성", "필요하다", "어렵다", "쉽다",
)

KO_STOP = set("""
속보 단독 영상 포토 사진 그래픽 카드 뉴스 오늘 내일 어제 지난 이번 올해 내년 최초 최대 최소
관련 대한 위한 통해 대해 따르면 이날 현재 당시 향후 이후 이전 사이 가운데 가장 매우 아주 모두
일부 전체 각각 우리 국내 해외 글로벌 세계 개최 발표 공개 확정 논란 논의 요구 촉구 예정 계획 추진
검토 시작 완료 마감 돌입 기록 달성 돌파 상승 하락 급등 급락 반등 보합 강세 약세 상승세 하락세
증가 감소 확대 축소 개선 악화 기자 종합 분석 전망 인터뷰 특별 기획 현장 단계 경우 때문에 그러나
하지만 그리고 또한 어떤 오랜 직접 사실상 사실 오는 이어 계속 잇따라 함께 다시 벌써 이미 아직
여전히 특히 반면 다만 결국 역시 물론 우선 당초 예상보다 지난해 올해 상반기 하반기 1분기 2분기
3분기 4분기 분기 연간 월간 일간 주간 매일 매주 매달 정부 국회 법원 검찰 경찰 대통령 장관 의원
위원회 당국 당정 여야 관계자 측 발언 회견 브리핑 성명 논평 기자회견 대책 방안 조치 시행 적용
발생 사고 사건 피해 지원 대응 예방 점검 강화 마련 결정 판단 선택 가능 불가 필요 요청 제안
만에 위해 이유 하루 가지 이상 이견 해소 불가피 관측 여부 체제 진전 공방 사무실 활용 비판 임명
반발 연속 위기 사업 투자 시장 경기 외국인 매도 매각 수출 수입 전국 사이버 내용 문제 상황
과정 결과 영향 의미 평가 주장 의견 입장 반응 태도 움직임 행보 선택 요인 배경 원인 전망치
예상치 기록적 역대 최고치 최저치 사상 최대 규모 수준 규모 비중 비율 지표 통계 자료
증권사 리포트 목표주가 투자의견 컨센서스 전략 전략가 전문가 연구원 교수 위원 이사 대표 사장
회장 부회장 사무총장 총장 원장 관장 청장 처장 차관 비서관 대변인 수석 보좌관 의장 위원장
국무총리 대통령실 청와대 여당 야당 국민당 민주당 국힘 조국혁신당 개혁신당 진보당 정의당
서울 부산 대구 인천 광주 대전 울산 세종 경기 강원 충북 충남 전북 전남 경북 경남 제주
한국 미국 중국 일본 러시아 북한 대만 홍콩 우크라이나 이스라엘 이란 유럽
세종대 대학원 맞손 양성 인재 협약 위탁매매 달러어치 약보합 일제히 역대급 새내기 본격화 투자처 지방이전 정책독립 독립성 나랏빚 대미투자 충청권 과천선 더스마트컴퍼니 발전기금 전주대 부동산국토정보학 사업체 프로젝트 주주배정 중개시장 에이전트 포용금융 이승엽 한국서
""".split())

KO_ACRONYMS = {"AI", "ETF", "IPO", "LTV", "DSR", "CPI", "PCE", "GDP", "M&A", "PER", "PBR", "ROE",
               "GTX", "HUG", "LH", "PF", "NPL", "ISA", "IRP", "TDF", "MMF", "CMA", "RP", "CB", "BW",
               "S-Oil", "GS", "NAVER", "POSCO", "KT", "LG", "SK", "HD", "KB", "DB", "CJ", "HLB"}

EN_STOP = set("""
a an the and or but if then than so as of to in on at by for from with without within into over
under about against between during before after above below up down out off is are was were be
been being am do does did done have has had having will would shall should can could may might
must it its they them their there here this that these those he she his her we our you your i me
my not no nor yes more most less least very much many some any each every all both few other
another such only own same too just now once again also still even ever never always often
sometimes usually new old big small large great good bad best worst top high low first last next
previous early late recent latest today tonight tomorrow yesterday week weekly weekend month
monthly year yearly annual day daily hour hours minute minutes time times make makes made making
say says said saying tell tells told ask asks asked call calls called use uses used using show
shows showed shown report reports reported reporting get gets got getting go goes went going
come comes came coming take takes took taken taking give gives gave given see sees saw seen look
looks looked looking want wants wanted need needs needed know knows knew known think thinks thought
find finds found keep keeps kept put puts set sets grow grows grew growing rise rises rose
rising fall falls fell falling jump jumps jumped jumping drop drops dropped dropping cut cuts
cutting hit hits hitting plan plans planned planning face faces faced facing ahead back story
stories update updates live watch video videos photo photos read breaking exclusive analysis
opinion editorial column view views world national local politics sport sports entertainment
tech technology science health lifestyle culture travel weather according citing cite cites
data poll survey study research found experts expert officials official authorities department
ministry court judge police investigators investigation probe review commission agency group
association union party team club fans game season match coach player players cup league
championship title win wins won lose loses lost score scores goal goals vs president minister
leader chief chair spokesperson statement year-on-year compared amid despite aftermath week-long
months-long what why how who whom whose which when where whether since ago yet per via including
includes include among across around near almost nearly several hundreds dozens millions billion
million thousand former dec jan feb mar apr jun jul aug sep oct nov now still even many much
without also says reports said week weeks month months year years day days hour hours people
person country countries state states city cities company companies group groups government
here there where when while during before after again against about above below under over
between through onto upon toward towards off out away back down up in on at by for from of to
will would can could should may might must shall do does did done doing get gets got getting
turn turns turned turning continue continues continued continuing begin begins began begun
starting start starts started keep keeps kept hold holds held lose loses lost win wins won
meet meets met meeting called call calls use used using work works worked working week's month's
year's today's tomorrow's world's nation's country's first second third fourth fifth last next
CEO CFO COO CTO chairman chairwoman spokesperson spokesman spokeswoman official officials
Reuters Bloomberg cnbc yahoo finance marketwatch barron's fortune forbes
market markets stock stocks share shares sales rate rates interest record change unit results case like run
news deals deal expected major higher lower forecast surge key services service cash end right business
better worth buy sell price prices value fair bargain financial investment industrial supply split year-end
underperforms friday monday tuesday wednesday thursday saturday sunday january february march april may june
july august september october november december CEO CFO COO CTO chairman chairwoman spokesman spokeswoman
analysts analyst investor investors buyers buyer sellers seller developer developers trading trades trader
traders rally selloff sell-off gains gain losses loss jump jumps climber climb slide slip decline declines
advance advances surge surges plunge plunges tumble tumbles drop drops fall falls rise rises soar soars
hikes hike trillion billion million billion partnership control air one two three four five six seven eight nine ten
largest tops full test rules means likely raises raise agents takeaways life prediction warns points concerns
industry retail holiday growth inc priced beat beats biggest push pushed pull pulls adds added adding
reports reported earlier later week-long year-long month-long says said monthly quarterly
""".split())

EN_BIGRAM_OK = True

ZH_STOP_CHARS = set("的了在和與与及為为將将被對对從从到有也都很更就而或等嗎吗呢吧啊於于向把讓让給给個个這这那哪誰谁什麼什么怎麼怎么就还還又再才只已曾经經由以之其此該该本各每")
ZH_STOP = set("""
最新 消息 新聞 新闻 報導 报道 記者 记者 編輯 编辑 影片 視頻 视频 網友 网友 熱議 热议 曝光 回應 回应
宣布 表示 指出 認為 认为 分析 預測 预测 警告 呼籲 呼吁 要求 啟動 启动 發布 发布 舉行 举行 召開
召开 通過 通过 實施 实施 推進 推进 加強 加强 提升 擴大 扩大 持續 持续 首次 最高 最低 全球 國際
国际 國內 国内 今天 今日 昨天 明天 目前 今年 明年 去年 上週 本周 本月 上個月 現在 现在 可能
已經 已经 正在 進行 進行 可以 什麼 什么 如何 為何 为什么 為什麼 一個 这个 這個 我們 我们 他們
他们 你們 你们 自己 其中 以及 但是 不過 不过 因為 因为 所以 如果 雖然 虽然 而且 或者 還是 还是
這樣 这样 那樣 那样 一樣 一样 更多 很多 不少 一些 所有 部分 全部 主要 重要 相關 相关 針對 针对
關於 关于 對於 对于 由於 由于 根據 根据 顯示 显示 數據 数据 統計 统计 報告 报告 調查 调查 研究
顯示出 指出 提到 寫道 写道 強調 强调 透露 獲悉 获悉 據悉 据悉 消息人士 知情人士 網傳 网传
""".split())
ZH_DICT_TERMS = None  # (미사용)


def _ko_terms(title: str) -> list[str]:
    text = re.sub(r"\[[^\]]*\]|\([^)]*\)|【[^】]*】", " ", title)
    text = re.sub(r"[\"'“”‘’「」『』]", " ", text)
    out = []
    for raw in re.findall(r"[0-9A-Za-z가-힣]+", text):
        tok = raw.strip()
        if not tok:
            continue
        if re.fullmatch(r"[0-9]+", tok):
            continue
        if re.fullmatch(r"[A-Za-z0-9&.\-]+", tok):  # acronym / English token in Korean headline
            up = tok.upper()
            if up in KO_ACRONYMS or (tok.isupper() and len(tok) >= 2):
                out.append(tok if tok.isupper() else up)
            continue
        # Hangul (possibly with digits like 2차전지)
        if len(tok) < 2:
            continue
        if tok in KO_DICT_ALL:
            out.append(tok)
            continue
        if tok.endswith(KO_SKIP_SUFFIX) and len(tok) >= 4:
            continue
        base = tok
        for suf in KO_PARTICLES:
            if len(base) - len(suf) >= 2 and base.endswith(suf):
                base = base[: -len(suf)]
                break
        if len(base) < 2 or base in KO_STOP or base.endswith(KO_SKIP_SUFFIX):
            continue
        if re.search(r"(은|는|이|가|을|를|의|에|로|와|과)$", base) and base not in KO_DICT_ALL:
            # 한 번 더 입자 제거 (예: '금리에는')
            for suf in KO_PARTICLES:
                if len(base) - len(suf) >= 2 and base.endswith(suf):
                    cand = base[: -len(suf)]
                    if cand in KO_DICT_ALL or len(cand) >= 2:
                        base = cand
                        break
        if base in KO_STOP or len(base) < 2:
            continue
        if base not in KO_DICT_ALL:
            # 사전에 없는 일반 토큰은 3글자 이상·숫자 없음·서술어 어미 아님만 허용
            if len(base) < 3 or re.search(r"[0-9]", base) or base.endswith(KO_VERB_END):
                continue
        out.append(base)
    return out


def _en_terms(title: str):
    """영어 제목 → [(소문자, 원형)] — 불용어 제거 전 원토큰."""
    words = re.findall(r"[A-Za-z][A-Za-z0-9&'\-]*", title)
    toks = []
    for w in words:
        w2 = w.strip("'-\u2019\u2018")
        if w2.lower().endswith("'s"):
            w2 = w2[:-2]
        low = w2.lower().strip("'-\u2019\u2018")
        if not low or len(low) < 2:
            continue
        if low in {"vs"}:
            continue
        toks.append((low, w2))
    return toks


def _zh_terms(title: str) -> list[str]:
    text = re.sub(r"【[^】]*】|\[[^\]]*\]|\([^)]*\)|（[^）]*）", " ", title)
    hits = []
    for term in ZH_DICT_ALL:
        if term in text:
            hits.append(term)
    return hits


def _zh_ngrams(title: str) -> list[str]:
    text = re.sub(r"【[^】]*】|\[[^\]]*\]|\([^)]*\)|（[^）]*）", " ", title)
    grams = set()
    for seq in re.findall(r"[\u4e00-\u9fff]+", text):
        n = len(seq)
        for size in (2, 3, 4, 5):
            for i in range(0, n - size + 1):
                g = seq[i:i + size]
                if g[0] in ZH_STOP_CHARS or g[-1] in ZH_STOP_CHARS:
                    continue
                if g in ZH_STOP:
                    continue
                if any(ch in ZH_STOP_CHARS for ch in g):
                    # 내부에 조사·부사성 글자가 있으면 구절이 아니다
                    continue
                grams.add(g)
    return list(grams)


def _dict_terms(lang: str, which: str) -> list[str]:
    if which == "general":
        raw = GENERAL[lang]
    else:
        raw = DICT[lang][which]
    if isinstance(raw, list):
        return list(raw)
    if lang == "en":
        return [p.strip() for p in re.split(r"[,\n]+", raw) if p.strip()]
    return raw.split()


DICT_LISTS = {lang: {which: _dict_terms(lang, which) for which in ("realestate", "stock", "general")}
             for lang in DICT}
KO_DICT_ALL = set(DICT_LISTS["ko"]["realestate"]) | set(DICT_LISTS["ko"]["stock"]) | set(DICT_LISTS["ko"]["general"])
EN_DICT_ALL = set(DICT_LISTS["en"]["realestate"]) | set(DICT_LISTS["en"]["stock"]) | set(DICT_LISTS["en"]["general"])
ZH_DICT_ALL = set(DICT_LISTS["zh"]["realestate"]) | set(DICT_LISTS["zh"]["stock"]) | set(DICT_LISTS["zh"]["general"])
MIN_NEWS_RAW = 1.5      # 뉴스 헤드라인 기반 사전 용어: 가중 등장 약 2건 이상
MIN_EN_GENERAL_RAW = 2.0  # 영어 일반 단어: 가중 등장 약 2~3건 이상
MIN_DICT_RAW = 1.0        # 부동산·주식 사전 용어 최소 가중 등장
MAX_ITEMS = 250           # JSON에 담는 최대 후보 수(전체 TOP 100 + 카테고리 필터용 하위 후보)
EN_DISPLAY_OVERRIDE = {
    "s&p": "S&P", "s&p 500": "S&P 500", "s&p 500 index": "S&P 500 index",
    "dow jones": "Dow Jones", "dow jones industrial average": "Dow Jones Industrial Average",
    "nasdaq": "Nasdaq", "nasdaq composite": "Nasdaq Composite", "wall street": "Wall Street",
    "federal reserve": "Federal Reserve", "real estate": "Real estate",
    "commercial real estate": "Commercial real estate", "housing market": "Housing market",
    "mortgage rates": "Mortgage rates", "mortgage rate": "Mortgage rate",
    "interest rates": "Interest rates", "interest rate": "Interest rate",
    "stock market": "Stock market", "artificial intelligence": "Artificial intelligence",
    "white house": "White House", "supreme court": "Supreme Court", "jensen huang": "Jensen Huang",
    "elon musk": "Elon Musk", "tim cook": "Tim Cook", "warren buffett": "Warren Buffett",
    "sam altman": "Sam Altman", "xi jinping": "Xi Jinping", "kim jong un": "Kim Jong Un",
    "new york": "New York", "los angeles": "Los Angeles", "united nations": "United Nations",
    "european union": "European Union", "saudi arabia": "Saudi Arabia", "south korea": "South Korea",
    "hong kong": "Hong Kong", "taylor swift": "Taylor Swift", "star wars": "Star Wars",
    "black friday": "Black Friday", "cyber monday": "Cyber Monday", "box office": "Box office",
    "trade war": "Trade war", "trade deal": "Trade deal", "peace deal": "Peace deal",
    "debt ceiling": "Debt ceiling", "government shutdown": "Government shutdown",
    "approval rating": "Approval rating", "plane crash": "Plane crash", "winter storm": "Winter storm",
    "epstein files": "Epstein files", "home sales": "Home sales", "new home sales": "New home sales",
    "existing home sales": "Existing home sales", "home prices": "Home prices",
    "house prices": "House prices", "price target": "Price target", "market cap": "Market cap",
    "bull market": "Bull market", "bear market": "Bear market", "record высокий": "Record high",
    "record high": "Record high", "all-time high": "All-time high", "hedge fund": "Hedge fund",
    "hedge funds": "Hedge funds", "rate cut": "Rate cut", "rate hike": "Rate hike",
    "jobs report": "Jobs report", "earnings call": "Earnings call", "earnings season": "Earnings season",
    "short selling": "Short selling", "price target": "Price target", "mutual fund": "Mutual fund",
    "dividend yield": "Dividend yield", "credit rating": "Credit rating", "yield curve": "Yield curve",
    "small business": "Small business", "big tech": "Big tech", "tech stocks": "Tech stocks",
    "housing starts": "Housing starts", "building permits": "Building permits",
}



def _display_word(low: str, word_forms: dict[str, dict[str, int]]) -> str:
    forms = word_forms.get(low)
    if not forms:
        return low
    total = sum(forms.values())
    cap = sum(v for f, v in forms.items() if f[:1].isupper())
    upper = sum(v for f, v in forms.items() if f.isupper() and len(f) <= 6)
    if upper >= total * 0.6:
        return low.upper()
    if cap >= total * 0.6:
        return low[0].upper() + low[1:].lower()
    return low


def display_en(low: str, word_forms: dict[str, dict[str, int]]) -> str:
    return " ".join(_display_word(w, word_forms) for w in low.split())


# ─────────────────────────────────────────────────────────────────────────────
# 4. 점수 집계
# ─────────────────────────────────────────────────────────────────────────────

def norm_key(term: str, lang: str) -> str:
    t = re.sub(r"\s+", " ", term).strip()
    return t.lower() if lang == "en" else t


def extract_terms(lang: str, title: str) -> list[str]:
    """헤드라인 1건 → 중복 없는 용어 키 목록."""
    if lang == "ko":
        terms = _ko_terms(title)
        return sorted(set(terms))
    if lang == "en":
        toks = _en_terms(title)  # list[(low, orig)]
        words = [t[0] for t in toks]
        unis = set(words)
        bigs = set()
        for a, b in zip(words, words[1:]):
            if a != b:
                bigs.add(a + " " + b)
        return sorted(unis | bigs)
    # zh: 중국어는 형태소 분리기가 없으므로 사전 매칭만 사용(신뢰도 높은 용어만)
    terms = _zh_terms(title)
    return sorted(set(terms))


def fetch_feed(feed: dict, now: datetime) -> dict:
    res = {"id": feed["id"], "ok": False, "error": None, "items": [], "fetched": 0}
    try:
        raw = http_get(feed["url"], timeout=HTTP_TIMEOUT, tries=HTTP_TRIES,
                       accept_lang={"ko": "ko-KR,ko;q=0.9", "en": "en-US,en;q=0.9",
                                    "zh": "zh-TW,zh;q=0.9,zh-HK;q=0.8"}.get(feed.get("lang", ""), None))
        if feed["kind"] == "gtrends":
            res["items"] = parse_gtrends(raw)
        elif feed["kind"] == "baidu":
            res["items"] = parse_baidu(raw)
        else:
            res["items"] = parse_gnews(raw, now)
        res["fetched"] = len(res["items"])
        res["ok"] = len(res["items"]) > 0
        if not res["items"]:
            res["error"] = "empty feed"
    except Exception as exc:  # noqa: BLE001
        res["error"] = f"{type(exc).__name__}: {str(exc)[:160]}"
    return res


GEN_SET = {lang: set(DICT_LISTS[lang]["general"]) for lang in DICT_LISTS}


def classify(keyword: str, lang: str) -> str:
    k = keyword.lower() if lang == "en" else keyword
    if k in GEN_SET[lang]:
        return "general"
    re_hits = 0
    st_hits = 0
    if lang == "en":
        for term in DICT_LISTS["en"]["realestate"]:
            if re.search(r"(?<![a-z])" + re.escape(term) + r"(?![a-z])", k):
                re_hits += 1
        for term in DICT_LISTS["en"]["stock"]:
            if re.search(r"(?<![a-z])" + re.escape(term) + r"(?![a-z])", k):
                st_hits += 1
    else:
        re_hits = sum(1 for t in DICT_LISTS[lang]["realestate"] if t in k)
        st_hits = sum(1 for t in DICT_LISTS[lang]["stock"] if t in k)
    if re_hits == 0 and st_hits == 0:
        return "general"
    return "realestate" if re_hits >= st_hits else "stock"


def build_language(lang: str, prev: dict | None, now: datetime, out_dir: Path,
                   pool: ThreadPoolExecutor) -> dict:
    feeds = FEEDS[lang]
    feed_defs = [dict(f, lang=lang) for f in feeds]
    results = {}
    futs = {pool.submit(fetch_feed, f, now): f for f in feed_defs}
    for fut in as_completed(futs):
        f = futs[fut]
        results[f["id"]] = fut.result()

    # 영어 단어별 표면형(대소문자) 통계
    word_forms: dict[str, dict[str, int]] = {}
    # 소스별 원점수: contrib_raw[feed_id][key] = raw
    contrib_raw: dict[str, dict[str, float]] = {}
    extra: dict[str, dict] = {}
    direct_keys: set[str] = set()   # Trends·Baidu 처럼 통째로 키워드가 되는 소스
    for f in feed_defs:
        r = results[f["id"]]
        raw_map: dict[str, float] = {}
        if not r["ok"]:
            contrib_raw[f["id"]] = raw_map
            continue
        if f["kind"] == "gtrends":
            for it in r["items"]:
                k = norm_key(it["title"], lang)
                raw_map[k] = raw_map.get(k, 0.0) + it["raw"]
                extra.setdefault(k, {}).setdefault("trends", []).append(it["title"])
                direct_keys.add(k)
        elif f["kind"] == "baidu":
            for it in r["items"]:
                k = norm_key(it["title"], lang)
                raw_map[k] = raw_map.get(k, 0.0) + it["raw"]
                x = extra.setdefault(k, {})
                x["baidu"] = {"word": it["title"], "url": it.get("url", "")}
                direct_keys.add(k)
        else:
            for it in r["items"]:
                w = it["weight"]
                if lang == "en":
                    toks = _en_terms(it["title"])
                    words = [t[0] for t in toks]
                    for low, orig in toks:
                        wf = word_forms.setdefault(low, {})
                        wf[orig] = wf.get(orig, 0) + 1
                    terms: set[str] = set()
                    for low in words:
                        if low in EN_STOP:
                            continue
                        if len(low) == 2 and low not in {"ai", "us", "uk", "eu"}:
                            continue
                        terms.add(low)
                    for idx in range(len(words) - 1):
                        a, b = words[idx], words[idx + 1]
                        phrase = a + " " + b
                        if phrase in EN_DICT_ALL:   # 사전에 있는 구(句)만 bigram 키워드로
                            terms.add(phrase)
                    for term in terms:
                        raw_map[term] = raw_map.get(term, 0.0) + w
                        x = extra.setdefault(term, {})
                        if "headline" not in x:
                            x["headline"] = it["title"][:140]
                else:
                    for term in extract_terms(lang, it["title"]):
                        raw_map[term] = raw_map.get(term, 0.0) + w
                        x = extra.setdefault(term, {})
                        if "headline" not in x:
                            x["headline"] = it["title"][:140]
        contrib_raw[f["id"]] = raw_map

    # 후보 자격: 뉴스에서 나온 용어는 가중 등장 MIN_NEWS_RAW 이상이어야 한다
    gnews_ids = {f["id"] for f in feed_defs if f["kind"] == "gnews"}
    news_raw: dict[str, float] = {}
    for fid in gnews_ids:
        for k, v in contrib_raw[fid].items():
            news_raw[k] = news_raw.get(k, 0.0) + v
    re_stock_set = set(DICT_LISTS[lang]["realestate"]) | set(DICT_LISTS[lang]["stock"])
    gen_set = set(DICT_LISTS[lang]["general"])
    eligible = set(direct_keys)
    for k, v in news_raw.items():
        if k in direct_keys:
            continue
        if k in re_stock_set:
            # 부동산·주식 사전 용어는 1건만 나와도 카테고리 후보로 (전체 TOP 100은 점수순이라 하위권)
            if v >= MIN_DICT_RAW:
                eligible.add(k)
        elif k in gen_set:
            if v >= MIN_NEWS_RAW:
                eligible.add(k)
        elif lang == "en":
            if " " in k:
                continue            # 사전에 없는 영어 bigram 은 쓰지 않는다
            if len(k) >= 3 and v >= MIN_EN_GENERAL_RAW:
                eligible.add(k)     # 일반 단어는 2~3건 이상·3글자 이상
        else:
            if v >= MIN_NEWS_RAW:
                eligible.add(k)

    # 정규화 기여: 소스 종류별 정규화 × weight
    #   뉴스   : raw / max
    #   Trends : 0.55·log정규화 + 0.45·순위정규화 (approx_traffic 이 100·500·1000+ 로 뭉쳐서)
    #   Baidu  : 순위감쇠 (hotScore 가 300만~790만으로 평탄해서)
    contrib: dict[str, dict[str, float]] = {}
    for f in feed_defs:
        rm_all = contrib_raw[f["id"]]
        rm = {k: v for k, v in rm_all.items() if k in eligible and v > 0}
        if not rm:
            continue
        w = float(f["weight"])
        kind = f["kind"]
        if kind in ("gtrends", "baidu"):
            vals = sorted(rm.items(), key=lambda kv: (-kv[1], list(rm).index(kv[0])))
            k_n = len(vals)
            ranks: dict[str, float] = {}
            i = 0
            while i < k_n:
                j = i
                while j + 1 < k_n and abs(vals[j + 1][1] - vals[i][1]) < 1e-9:
                    j += 1
                avg = (i + j) / 2.0
                for t in range(i, j + 1):
                    ranks[vals[t][0]] = avg
                i = j + 1
            maxv = max(rm.values())
            for k, v in rm.items():
                if kind == "gtrends":
                    log_norm = math.log1p(v) / math.log1p(maxv) if maxv > 0 else 0.0
                    rank_norm = 1.0 - (ranks[k] / (k_n - 1)) if k_n > 1 else 1.0
                    n = 0.55 * log_norm + 0.45 * rank_norm
                else:
                    n = (1.0 - ranks[k] / k_n) ** 1.25 if k_n > 0 else 0.0
                c = n * w
                if c > 0:
                    contrib.setdefault(k, {})[f["id"]] = c
        else:
            mx = max(rm.values())
            if mx <= 0:
                continue
            for k, v in rm.items():
                c = (v / mx) * w
                if c > 0:
                    contrib.setdefault(k, {})[f["id"]] = c

    # en: bigram에 포함된 단어의 unigram은 bigram 기여가 더 크면 제거
    if lang == "en":
        big_keep = {k for k in eligible if " " in k and k not in direct_keys and news_raw.get(k, 0) >= MIN_NEWS_RAW}
        for k in list(contrib.keys()):
            if " " in k and k not in big_keep and k not in direct_keys:
                contrib.pop(k, None)
        big_by_word: dict[str, float] = {}
        for bk in big_keep:
            bc = sum(contrib.get(bk, {}).values())
            for p in bk.split():
                big_by_word[p] = big_by_word.get(p, 0.0) + bc
        for p, bc in big_by_word.items():
            if p in contrib and p not in direct_keys and " " not in p:
                uni_c = sum(contrib[p].values())
                if uni_c <= bc * 1.6:
                    contrib.pop(p, None)

    # zh: 사전 용어·직접 소스(Trends/Baidu) 키워드만 사용 — 일반 n-gram 추출은 하지 않는다
    for k in list(contrib.keys()):
        if k not in eligible:
            contrib.pop(k, None)

    # 총점 R
    totals = {k: sum(cd.values()) for k, cd in contrib.items()}
    if not totals:
        raise RuntimeError(f"{lang}: no keyword could be built")
    top_key = max(totals, key=lambda k: (totals[k], k))
    top_total = totals[top_key]
    ranked = sorted(totals.items(), key=lambda kv: (-kv[1], kv[0]))

    prev_scores = {}
    prev_ranks = {}
    if prev and isinstance(prev.get("items"), list):
        for it in prev["items"]:
            prev_scores[it.get("key") or it.get("keyword")] = it.get("score")
            prev_ranks[it.get("key") or it.get("keyword")] = it.get("rank")

    feed_short = {f["id"]: f.get("short", f["name"]) for f in feed_defs}
    feed_name = {f["id"]: f["name"] for f in feed_defs}
    feed_topic = {f["id"]: f["topic"] for f in feed_defs}

    items = []
    for rank, (key, tot) in enumerate(ranked[:MAX_ITEMS], start=1):
        score = int(round(10000.0 * tot / top_total))
        # 표시 키워드
        if lang == "en":
            if key in EN_DISPLAY_OVERRIDE:
                keyword = EN_DISPLAY_OVERRIDE[key]
            elif key in EN_DICT_ALL and " " in key:
                keyword = key[0].upper() + key[1:]
            else:
                keyword = display_en(key, word_forms)
        elif lang == "zh" and "baidu" in extra.get(key, {}):
            keyword = extra[key]["baidu"]["word"]
        elif "trends" in extra.get(key, {}):
            keyword = extra[key]["trends"][0]
        else:
            keyword = key
        # 소스 비중
        cd = contrib[key]
        parts = sorted(
            [{"id": sid, "name": feed_short.get(sid, sid), "share": round(c / tot, 4),
              "points": int(round(score * c / tot))} for sid, c in cd.items()],
            key=lambda x: -x["share"])
        # 카테고리: 사전 우선, 없으면 소스 주제 비중
        cat = classify(keyword, lang)
        if cat == "general":
            re_c = sum(c for sid, c in cd.items() if feed_topic.get(sid) == "realestate")
            st_c = sum(c for sid, c in cd.items() if feed_topic.get(sid) == "stock")
            if re_c >= tot * 0.5 and re_c > st_c:
                cat = "realestate"
            elif st_c >= tot * 0.5:
                cat = "stock"
        prev_score = prev_scores.get(key)
        delta = None if prev_score is None else int(round(score - prev_score))
        p_rank = prev_ranks.get(key)
        rank_delta = None if p_rank is None else int(p_rank - rank)
        item = {
            "rank": rank,
            "key": key,
            "keyword": keyword,
            "score": score,
            "delta": delta,
            "rankDelta": rank_delta,
            "category": cat,
            "topSourceId": parts[0]["id"],
            "topSource": feed_name.get(parts[0]["id"], parts[0]["name"]),
            "topSourceShare": round(parts[0]["share"], 3),
            "sources": parts,
            "news": (extra.get(key, {}).get("headline") or ""),
        }
        if lang == "zh" and extra.get(key, {}).get("baidu", {}).get("url"):
            item["url"] = extra[key]["baidu"]["url"]
        items.append(item)

    # 카테고리별 개수(TOP 100 기준)
    cats = {
        "all": len(items),
        "realestate": sum(1 for i in items if i["category"] == "realestate"),
        "stock": sum(1 for i in items if i["category"] == "stock"),
        "general": sum(1 for i in items if i["category"] == "general"),
    }

    used = []
    for f in feed_defs:
        r = results[f["id"]]
        used.append({
            "id": f["id"], "name": f["name"], "short": f.get("short", f["name"]),
            "kind": f["kind"], "topic": f["topic"], "weight": f["weight"],
            "ok": bool(r["ok"]), "items": r["fetched"], "error": r["error"],
        })

    payload = {
        "lang": lang,
        "label": LABELS[lang],
        "updatedAt": now.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "updatedAtKst": now.astimezone(KST).strftime("%Y-%m-%d %H:%M KST"),
        "refreshMinutes": REFRESH_MINUTES,
        "refreshMode": "actions" if os.environ.get("GITHUB_ACTIONS") == "true" else "snapshot",
        "refreshNote": ("매일 13:00 자동 갱신" if os.environ.get("GITHUB_ACTIONS") == "true"
                        else "현재 배포 스냅샷 · 매일 13:00 자동 갱신"),
        "scaleMax": 10000,
        "categories": cats,
        "poolSize": len(totals),
        "sourcesUsed": used,
        "sourcesMissing": MISSING_SOURCES[lang],
        "items": items,
    }
    return payload


# ─────────────────────────────────────────────────────────────────────────────
# 5. main
# ─────────────────────────────────────────────────────────────────────────────

def load_prev(path: Path) -> dict | None:
    try:
        if path.exists():
            return json.loads(path.read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return None
    return None


def main() -> int:
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:  # noqa: BLE001
        pass
    ap = argparse.ArgumentParser(description="Market Trends TOP 100 수집·집계")
    ap.add_argument("--out", default=str(Path(__file__).resolve().parent / "data"))
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--langs", default="ko,en,zh")
    ap.add_argument("--timeout", type=float, default=15.0, help="소스 요청 타임아웃(초)")
    ap.add_argument("--tries", type=int, default=2, help="소스 요청 재시도 횟수")
    args = ap.parse_args()
    global HTTP_TIMEOUT, HTTP_TRIES
    HTTP_TIMEOUT, HTTP_TRIES = args.timeout, args.tries

    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    now = datetime.now(timezone.utc)
    langs = [x.strip() for x in args.langs.split(",") if x.strip() in FEEDS]

    meta = {"updatedAt": now.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "updatedAtKst": now.astimezone(KST).strftime("%Y-%m-%d %H:%M KST"),
            "refreshMinutes": REFRESH_MINUTES, "langs": {}}
    rc = 0
    with ThreadPoolExecutor(max_workers=12) as pool:
        for lang in langs:
            p = out_dir / f"{lang}.json"
            prev = load_prev(p)
            try:
                payload = build_language(lang, prev, now, out_dir, pool)
            except Exception as exc:  # noqa: BLE001
                print(f"{lang}: FAILED — {exc}", file=sys.stderr)
                rc = 1
                meta["langs"][lang] = {"ok": False, "error": str(exc)[:200],
                                       "updatedAt": prev.get("updatedAt") if prev else None}
                continue
            tmp = p.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
            tmp.replace(p)
            ok_sources = [s for s in payload["sourcesUsed"] if s["ok"]]
            bad_sources = [s for s in payload["sourcesUsed"] if not s["ok"]]
            meta["langs"][lang] = {
                "ok": True, "items": len(payload["items"]), "poolSize": payload["poolSize"],
                "sourcesOk": len(ok_sources), "sourcesTotal": len(payload["sourcesUsed"]),
                "failedSources": [s["id"] for s in bad_sources],
                "updatedAt": payload["updatedAt"],
                "top3": [{"rank": i["rank"], "keyword": i["keyword"], "score": i["score"],
                          "category": i["category"], "topSource": i["topSource"]} for i in payload["items"][:3]],
            }
            if not args.quiet:
                print(f"\n== {lang} ({LABELS[lang]}) — {len(payload['items'])} items, pool {payload['poolSize']}")
                for s in payload["sourcesUsed"]:
                    flag = "OK " if s["ok"] else "ERR"
                    print(f"  [{flag}] {s['id']:<16} w={s['weight']:<3} items={s['items']:<4} {s['error'] or ''}")
                for i in payload["items"][:15]:
                    d = "NEW" if i["delta"] is None else f"{i['delta']:+d}"
                    shares = " ".join(f"{x['name']} {round(x['share']*100)}%" for x in i["sources"][:3])
                    print(f"  {i['rank']:>3}. {i['keyword'][:38]:<38} {i['score']:>5} {d:>6} [{i['category']:<10}] {shares}")

    meta_path = out_dir / "meta.json"
    tmp = meta_path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(meta, ensure_ascii=False, indent=1), encoding="utf-8")
    tmp.replace(meta_path)
    return rc


if __name__ == "__main__":
    sys.exit(main())
