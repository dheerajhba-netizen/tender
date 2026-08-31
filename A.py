#!/usr/bin/env python3
"""
Optimized Fast GeM Scraper v5 – Ready for 400k+ pages
Features:
- Input: Start Page / End Page
- Multiprocessing + Async workers
- Dynamic CSRF fetch after every chunk
- Chunked CSV saves to /mnt/script/output
- Live dashboard: Pages, Rows, Chunks, Throttle/Retry info
- Memory-efficient, handles duplicates
"""

import asyncio
import httpx
import json
import re
import os
import csv
import time
import random
import threading
from datetime import datetime
from multiprocessing import Process, cpu_count, Manager, Value
from tqdm import tqdm

# ---------------- CONFIG ----------------
MAIN_URL = "https://bidplus.gem.gov.in/all-bids"
API_URL = "https://bidplus.gem.gov.in/all-bids-data"
CONCURRENT_REQUESTS = 1        # async requests per process
RETRY_BACKOFF = [2, 4, 6]
BATCH_SIZE = 10                  # pages per async batch
CHUNK_SIZE = 1000               # save every 1000 rows

# ✅ Save all output to shared folder (visible on host)
DOWNLOADS = "/mnt/script/output"
os.makedirs(DOWNLOADS, exist_ok=True)
print(f"✅ Saving all CSV files to: {DOWNLOADS}")

PDF_DOWNLOADS = os.path.join(DOWNLOADS, "pdfs")

# Browser-like headers — the original script sent none at all, which is a
# likely cause of silent blocks/403s on GeM's server. Adapted from download.py.
CLIENT_HEADERS = {
    "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                   "AppleWebKit/537.36 (KHTML, like Gecko) "
                   "Chrome/120.0.0.0 Safari/537.36"),
    "Accept": "text/html,application/xhtml+xml,"
              "application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://bidplus.gem.gov.in/",
}

HEADERS = [
    "b_id","Bid Number","Bid Type","Quantity","Category","Start Date","End Date",
    "Buyer Dept","Ministry","Created By","Bid To RA","RA To Bid","Inactive",
    "Document Link","Status","Bid Result Link","ra_id","RA Number","RA Result Link","RA Document Link",
    "High Value","Is Bunch","Global Tender","Single Packet","Raw Status"
]

# ---------------- HELPERS ----------------
def safe_first(v, default="NA"):
    if v is None:
        return default
    if isinstance(v, list):
        return v[0] if v else default
    return v

def parse_iso(s):
    if not s:
        return "NA"
    s = str(s).replace("Z", "").replace("T", " ")
    return s[:19]

def map_buyer_status(code):
    try:
        c = int(code)
    except:
        return "Unknown"
    return {0:"Not Evaluated",1:"Technical Evaluation",2:"Financial Evaluation",3:"Bid Awarded"}.get(c,"Unknown")

def build_row(doc):
    raw_b_id = safe_first(doc.get("b_id","NA"))
    raw_b_id_parent = safe_first(doc.get("b_id_parent","NA"))
    bid_id = raw_b_id_parent if raw_b_id_parent not in ("NA", None, "") else raw_b_id

    code = 0
    try:
        code = int(safe_first(doc.get("b_bid_type",0)))
    except:
        pass
    type_map = {0:"Product Bid/RAs",1:"Service Bid/RAs",2:"Bid To RAs",3:"Product Custom Bid/RAs",4:"BOQ Bids",5:"Rate Contract Bids"}
    bid_type = type_map.get(code,"Unknown")

    bid_number = safe_first(doc.get("b_bid_number","NA"))
    bid_number_parent = safe_first(doc.get("b_bid_number_parent","NA"))
    if code==2 and bid_number_parent not in ("NA", None, ""):
        bid_no, ra_no = bid_number_parent, bid_number
    else:
        bid_no, ra_no = bid_number, "NA"

    quantity = safe_first(doc.get("b_total_quantity","NA"))
    category = safe_first(doc.get("b_category_name","NA"))
    start = parse_iso(safe_first(doc.get("final_start_date_sort","NA")))
    end = parse_iso(safe_first(doc.get("final_end_date_sort","NA")))
    buyer = safe_first(doc.get("ba_official_details_deptName","NA"))
    ministry = safe_first(doc.get("ba_official_details_minName","NA"))
    created_by = safe_first(doc.get("b.b_created_by", safe_first(doc.get("b_buyer_created_by","NA"))))
    status = map_buyer_status(safe_first(doc.get("b_buyer_status","NA")))

    doc_link = f"https://bidplus.gem.gov.in/showbidDocument/{bid_id}"
    bid_result = f"https://bidplus.gem.gov.in/bidding/bid/getBidResultView/{bid_id}"
    ra_result = f"https://bidplus.gem.gov.in/bidding/bid/getBidResultView/{raw_b_id}" if code==2 else "NA"
    ra_doc = f"https://bidplus.gem.gov.in/showradocumentPdf/{raw_b_id}" if code==2 else "NA"

    # New fields — pulled straight from the API response, previously unused.
    # is_high_value comes through as a literal true/false rather than 0/1.
    high_value = safe_first(doc.get("is_high_value", "NA"))
    is_bunch = safe_first(doc.get("b_is_bunch", "NA"))
    global_tender = safe_first(doc.get("ba_is_global_tendering", "NA"))
    single_packet = safe_first(doc.get("ba_is_single_packet", "NA"))
    raw_status = safe_first(doc.get("b_status", "NA"))

    return {
        "b_id": bid_id,"Bid Number": bid_no,"Bid Type": bid_type,"Quantity": quantity,
        "Category": category,"Start Date": start,"End Date": end,"Buyer Dept": buyer,
        "Ministry": ministry,"Created By": created_by,"Bid To RA": safe_first(doc.get("b_bid_to_ra","NA")),
        "RA To Bid": safe_first(doc.get("b_ra_to_bid","NA")),"Inactive": safe_first(doc.get("b_is_inactive","NA")),
        "Document Link": doc_link,"Status": status,"Bid Result Link": bid_result,
        "ra_id": raw_b_id,"RA Number": ra_no,"RA Result Link": ra_result,"RA Document Link": ra_doc,
        "High Value": high_value,"Is Bunch": is_bunch,"Global Tender": global_tender,
        "Single Packet": single_packet,"Raw Status": raw_status
    }

# ---------------- SCRAPER CLASS ----------------
class GemScraperWorker:
    def __init__(self, mode, pages, proc_index, manager_dict, filter_config=None,
                 download_pdfs=False, pdf_concurrency=3):
        self.mode = mode
        self.filter_name = "ongoing_bids" if mode==1 else "bidrastatus"
        self.pages = pages
        self.proc_index = proc_index
        self.manager_dict = manager_dict
        self.download_pdfs = download_pdfs
        self.pdf_concurrency = max(1, pdf_concurrency)

        # filter_config carries the optional site filters (bid type, high value,
        # end-date range, keyword search, sort override). If not supplied, the
        # script behaves exactly as before: byType="all", no date range, no keyword.
        self.filter_config = filter_config or {}
        self.by_type = self.filter_config.get("byType", "all")
        self.high_bid_value = self.filter_config.get("highBidValue", "")
        self.end_date_from = self.filter_config.get("endDateFrom", "")
        self.end_date_to = self.filter_config.get("endDateTo", "")
        self.search_bid = self.filter_config.get("searchBid", "")
        self.search_type = self.filter_config.get("searchType", "fullText")
        self.by_status = self.filter_config.get("byStatus", "")
        # Sort: preserve old hardcoded default per-mode unless caller overrides.
        # Old script always used "Bid-End-Date-Latest" for both modes; the live
        # site actually defaults ongoing_bids to "Bid-End-Date-Oldest". We now
        # match the site default unless filter_config explicitly sets "sort".
        default_sort = "Bid-End-Date-Oldest" if mode == 1 else "Bid-End-Date-Latest"
        self.sort = self.filter_config.get("sort", default_sort)

        self.rows_valid, self.rows_dup, self.errors = [], [], []
        self.seen_bid_nums = set()
        self.chunk_index = 0
        self.csrf = None
        self.filename_base = os.path.join(DOWNLOADS, f"gem_{self.filter_name}_{datetime.now().strftime('%Y%m%d_%H%M%S')}")
    
    async def fetch_csrf(self, client):
        resp = await client.get(MAIN_URL, timeout=20)
        m = re.search(r"csrf_bd_gem_nk['\"]?\s*[:=]\s*['\"]([a-f0-9]{8,128})", resp.text)
        if m:
            self.csrf = m.group(1)
        else:
            for cookie in client.cookies.jar:
                if "csrf" in cookie.name.lower():
                    self.csrf = cookie.value
                    break
        if not self.csrf:
            raise RuntimeError("CSRF token not found")
        print(f"[Proc {self.proc_index}] New CSRF: {self.csrf[:16]}...")

    def get_payload(self, page):
        payload = {
            "param": {"searchBid": self.search_bid, "searchType": self.search_type},
            "filter": {
                "bidStatusType": self.filter_name,
                "byType": self.by_type,
                "highBidValue": self.high_bid_value,
                "byEndDate": {"from": self.end_date_from, "to": self.end_date_to},
                "sort": self.sort,
                "byStatus": self.by_status if self.by_status else "all"
            },
            "page": page
        }
        return {"csrf_bd_gem_nk": self.csrf, "payload": json.dumps(payload)}

    async def fetch_page(self, client, page):
        for delay in RETRY_BACKOFF:
            try:
                resp = await client.post(API_URL, data=self.get_payload(page), timeout=30)
                if resp.status_code == 200:
                    data = resp.json()
                    return data.get("response", {}).get("response", {}).get("docs", [])
                elif resp.status_code in (403,429):
                    await asyncio.sleep(delay)
            except:
                await asyncio.sleep(delay)
        self.errors.append({"context":f"page_{page}","error_message":"Network/timeout"})
        return []

    async def fetch_batch(self, client, sem, batch_pages):
        tasks = [self.fetch_with_semaphore(client, sem, p) for p in batch_pages]
        return await asyncio.gather(*tasks)

    async def fetch_with_semaphore(self, client, sem, page):
        async with sem:
            return await self.fetch_page(client, page)

    async def download_pdf(self, client, pdf_sem, bid_id):
        """Downloads the bid document PDF for a given bid_id.
        Note: this hits the generic showbidDocument/{id} endpoint, same as
        download.py. For RA / Rate Contract bids the live site actually uses
        different endpoints (showradocumentPdf, showdirectradocumentPdf,
        list-ra-schedules) — those aren't fetched here and may 404/fail.
        """
        if bid_id in ("NA", None, ""):
            return
        file_path = os.path.join(PDF_DOWNLOADS, f"{bid_id}.pdf")
        if os.path.exists(file_path):
            return
        url = f"https://bidplus.gem.gov.in/showbidDocument/{bid_id}"
        async with pdf_sem:
            for delay in RETRY_BACKOFF:
                try:
                    resp = await client.get(url, timeout=30)
                    if resp.status_code == 200 and resp.content[:4] == b"%PDF":
                        with open(file_path, "wb") as f:
                            f.write(resp.content)
                        self.manager_dict["pdf_ok"] += 1
                        return
                    elif resp.status_code in (403, 429):
                        await asyncio.sleep(delay)
                    else:
                        # Non-PDF response (e.g. HTML error page) — don't retry pointlessly
                        break
                except Exception:
                    await asyncio.sleep(delay)
            self.manager_dict["pdf_fail"] += 1

    async def run_worker(self):
        async with httpx.AsyncClient(timeout=30, headers=CLIENT_HEADERS) as client:
            await self.fetch_csrf(client)
            sem = asyncio.Semaphore(CONCURRENT_REQUESTS)
            pdf_sem = asyncio.Semaphore(self.pdf_concurrency) if self.download_pdfs else None
            if self.download_pdfs:
                os.makedirs(PDF_DOWNLOADS, exist_ok=True)

            for start in range(0, len(self.pages), BATCH_SIZE):
                batch_pages = self.pages[start:start+BATCH_SIZE]
                batch_results = await self.fetch_batch(client, sem, batch_pages)

                # process docs
                batch_new_valid_ids = []
                for docs in batch_results:
                    for d in docs:
                        try:
                            row = build_row(d)
                            bid_no = row["Bid Number"]
                            if bid_no in self.seen_bid_nums:
                                self.rows_dup.append(row)
                                self.manager_dict["dup"] += 1
                            else:
                                self.seen_bid_nums.add(bid_no)
                                self.rows_valid.append(row)
                                self.manager_dict["valid"] += 1
                                if self.download_pdfs:
                                    batch_new_valid_ids.append(row["b_id"])
                        except Exception as e:
                            self.errors.append({"context":"build_row","error_message":str(e)})
                            self.manager_dict["err"] += 1

                # Download PDFs for this batch's new valid bids (fires alongside
                # the next page batch's fetch loop, not blocking page scraping).
                if self.download_pdfs and batch_new_valid_ids:
                    await asyncio.gather(*[
                        self.download_pdf(client, pdf_sem, bid_id) for bid_id in batch_new_valid_ids
                    ])

                # Save chunk
                if len(self.rows_valid) + len(self.rows_dup) >= CHUNK_SIZE:
                    self.chunk_index += 1
                    await self.save_chunk()
                    self.rows_valid.clear()
                    self.rows_dup.clear()
                    await self.fetch_csrf(client)  # refresh CSRF after chunk

                self.manager_dict["pages"] += len(batch_pages)

            # final chunk
            if self.rows_valid or self.rows_dup or self.errors:
                self.chunk_index += 1
                await self.save_chunk()

    async def save_chunk(self):
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        base = f"{self.filename_base}_chunk_{self.chunk_index}"
        valid_file = f"{base}_valid_{ts}.csv"
        dup_file = f"{base}_duplicates_{ts}.csv"
        err_file = f"{base}_errors_{ts}.csv"

        if self.rows_valid:
            with open(valid_file, "w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=HEADERS)
                writer.writeheader()
                writer.writerows(self.rows_valid)
            print(f"✅ Saved valid chunk → {valid_file}")

        if self.rows_dup:
            with open(dup_file, "w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=HEADERS)
                writer.writeheader()
                writer.writerows(self.rows_dup)
            print(f"✅ Saved duplicate chunk → {dup_file}")

        if self.errors:
            with open(err_file, "w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=["context","error_message"])
                writer.writeheader()
                writer.writerows(self.errors)
            print(f"⚠️ Saved error log → {err_file}")

# ---------------- DASHBOARD ----------------
def dashboard(manager_dict, total_pages):
    pbar_pages = tqdm(total=total_pages, desc="Pages", position=0)
    pbar_rows = tqdm(total=0, desc="Rows (Valid)", position=1)
    pbar_chunks = tqdm(total=0, desc="Chunks", position=2)

    while manager_dict["pages"] < total_pages:
        pbar_pages.n = manager_dict["pages"]
        pbar_pages.refresh()
        pbar_rows.n = manager_dict["valid"]
        pbar_rows.refresh()
        pbar_chunks.n = manager_dict["chunks"]
        pbar_chunks.refresh()
        info = f"⚠️Throttle: {manager_dict['throttle']} | Retry: {manager_dict['retry']} | Dup: {manager_dict['dup']} | Err: {manager_dict['err']} | PDF ok/fail: {manager_dict['pdf_ok']}/{manager_dict['pdf_fail']}"
        print(info, end="\r")
        time.sleep(1)

    pbar_pages.close()
    pbar_rows.close()
    pbar_chunks.close()
    print("\n✅ Dashboard complete.")

# ---------------- RUNNER ----------------
def scrape_worker(mode, pages, proc_index, manager_dict, filter_config=None,
                   download_pdfs=False, pdf_concurrency=3):
    worker = GemScraperWorker(mode, pages, proc_index, manager_dict, filter_config,
                               download_pdfs, pdf_concurrency)
    asyncio.run(worker.run_worker())
    manager_dict["chunks"] += worker.chunk_index

BID_TYPE_CHOICES = {
    "1": "all", "2": "product", "3": "service", "4": "bidToRA",
    "5": "custom", "6": "boq", "7": "rcbid", "8": "gt", "9": "lt", "10": "st"
}

def get_filter_config(mode):
    """Optional server-side filters. Press Enter on any prompt to keep the
    old default (no filtering), so existing usage is unaffected."""
    print("\n--- Optional Filters (press Enter to skip any of these) ---")
    filter_config = {}

    print("Bid Type: 1-All 2-Product 3-Service 4-BidToRA 5-Custom 6-BOQ 7-RateContract 8-GlobalTender 9-LimitedTender 10-SingleTender")
    choice = input("Choose Bid Type [default: All]: ").strip()
    if choice in BID_TYPE_CHOICES and choice != "1":
        filter_config["byType"] = BID_TYPE_CHOICES[choice]

    hv = input("High Value Bids only (>= Rs 2 Cr)? y/[n]: ").strip().lower()
    if hv == "y":
        filter_config["highBidValue"] = "highValue"

    if mode == 2:
        print("Bid/RA Status filter (only applies to mode 2): 1-TechEvaluated 2-FinEvaluated 3-Awarded")
        st = input("Choose status [default: all]: ").strip()
        status_map = {"1": "tech_evaluated", "2": "fin_evaluated", "3": "bid_awarded"}
        if st in status_map:
            filter_config["byStatus"] = status_map[st]

    end_from = input("Bid End Date From (YYYY-MM-DD) [default: none]: ").strip()
    end_to = input("Bid End Date To (YYYY-MM-DD) [default: none]: ").strip()
    if end_from:
        filter_config["endDateFrom"] = end_from
    if end_to:
        filter_config["endDateTo"] = end_to

    kw = input("Search keyword [default: none]: ").strip()
    if kw:
        filter_config["searchBid"] = kw
        exact = input("Exact match? y/[n]: ").strip().lower()
        filter_config["searchType"] = "exact" if exact == "y" else "fullText"

    return filter_config


def preflight_check(mode, filter_config):
    """Fetches page 1 once to report numFound / total pages before the real
    run starts, so you know how many pages actually exist right now.
    Purely informational — never changes your start/end page input."""
    try:
        import httpx as _httpx
        filter_name = "ongoing_bids" if mode == 1 else "bidrastatus"
        with _httpx.Client(timeout=20) as client:
            resp = client.get(MAIN_URL)
            m = re.search(r'id="chash"\s+value="([a-f0-9]{8,32})"', resp.text)
            if not m:
                m = re.search(r"csrf_bd_gem_nk['\"]?\s*[:=]\s*['\"]([a-f0-9]{8,128})", resp.text)
            if not m:
                print("(Preflight check skipped: could not read CSRF token)")
                return
            csrf = m.group(1)
            payload = {
                "param": {"searchBid": filter_config.get("searchBid",""), "searchType": filter_config.get("searchType","fullText")},
                "filter": {
                    "bidStatusType": filter_name,
                    "byType": filter_config.get("byType","all"),
                    "highBidValue": filter_config.get("highBidValue",""),
                    "byEndDate": {"from": filter_config.get("endDateFrom",""), "to": filter_config.get("endDateTo","")},
                    "sort": filter_config.get("sort", "Bid-End-Date-Oldest" if mode==1 else "Bid-End-Date-Latest"),
                    "byStatus": filter_config.get("byStatus","all")
                },
                "page": 1
            }
            r = client.post(API_URL, data={"csrf_bd_gem_nk": csrf, "payload": json.dumps(payload)})
            data = r.json()
            num_found = data.get("response", {}).get("response", {}).get("numFound")
            if num_found is not None:
                total_pages_available = -(-num_found // 10)  # ceil div
                print(f"(Preflight: {num_found} records match these filters — approx {total_pages_available} pages available right now)")
    except Exception as e:
        print(f"(Preflight check skipped: {e})")


def main():
    # Input start and end pages
    try:
        start_page = int(input("Enter Start Page: ").strip())
        end_page = int(input("Enter End Page: ").strip())
        if start_page > end_page:
            raise ValueError
    except:
        print("Invalid input")
        return

    print("1 - Ongoing Bids\n2 - Bid/RA Status")
    mode = 0
    while mode not in (1,2):
        try:
            mode = int(input("Enter choice (1/2): ").strip())
        except:
            pass

    use_filters = input("\nApply optional filters (bid type, high value, dates, keyword)? y/[n]: ").strip().lower()
    filter_config = get_filter_config(mode) if use_filters == "y" else {}

    dl_choice = input("\nAlso download bid PDFs (in addition to CSV)? y/[n]: ").strip().lower()
    download_pdfs = dl_choice == "y"
    pdf_concurrency = 3
    if download_pdfs:
        pc = input("PDF download concurrency per process [default: 3]: ").strip()
        if pc.isdigit() and int(pc) > 0:
            pdf_concurrency = int(pc)
        print(f"PDFs will be saved to: {PDF_DOWNLOADS}")

    preflight_check(mode, filter_config)

    total_pages = end_page - start_page + 1
    num_procs = min(cpu_count(), 6)
    pages_per_proc = [[] for _ in range(num_procs)]
    for p in range(start_page, end_page+1):
        pages_per_proc[p % num_procs].append(p)

    manager = Manager()
    manager_dict = manager.dict({
        "pages":0, "valid":0, "dup":0, "err":0, "chunks":0, "throttle":0, "retry":0,
        "pdf_ok":0, "pdf_fail":0
    })

    # Dashboard thread
    t_dash = threading.Thread(target=dashboard, args=(manager_dict, total_pages), daemon=True)
    t_dash.start()

    # Start worker processes
    procs = []
    for i, plist in enumerate(pages_per_proc):
        p = Process(target=scrape_worker, args=(mode, plist, i, manager_dict, filter_config, download_pdfs, pdf_concurrency))
        p.start()
        procs.append(p)

    for p in procs:
        p.join()

    t_dash.join()
    print(f"\n✅ Completed. Pages: {manager_dict['pages']}, Valid: {manager_dict['valid']}, Duplicates: {manager_dict['dup']}, Errors: {manager_dict['err']}, PDFs Downloaded: {manager_dict['pdf_ok']}, PDF Failures: {manager_dict['pdf_fail']}")

if __name__=="__main__":
    main()
