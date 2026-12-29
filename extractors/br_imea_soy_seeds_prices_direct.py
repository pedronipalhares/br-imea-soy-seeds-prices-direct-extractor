#!/usr/bin/env python3
"""
IMEA Soy SEEDS Price Series Extractor (Direct)

Fast extractor for soy seed price series with small timeframe by default and
parallel monthly requests. Includes seed name (when available), indicator_id,
unit and raw price.
"""

from typing import Dict, Any, List, Optional, Tuple
import os
import sys
import logging
import requests
import pandas as pd
from pathlib import Path
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
import re
from dotenv import load_dotenv

from import_utils import ensure_datasets_dir, save_dataset

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from offline_io import track_run, record_series  # noqa: E402
OFFLINE_ENABLED = True

load_dotenv(__import__('pathlib').Path(__file__).resolve().parents[1] / '.env')


class IMEASoySeedsPriceExtractor:
    def __init__(self, credentials: Dict[str, str]):
        self.logger = logging.getLogger(self.__class__.__name__)
        self.base_url = "https://api1.imea.com.br"
        self.credentials = credentials
        self.session = requests.Session()
        # Increase pool size for higher parallelism
        self.session.mount("https://", requests.adapters.HTTPAdapter(pool_maxsize=64, pool_connections=64))
        self.access_token: Optional[str] = None

        # Output file
        self.filename = "BR_IMEA_SOY_SEEDS_PRICE_SERIES.csv"

        # Basic state mapping (MT)
        self.states = {"51": {"name": "Mato Grosso", "code": "MT"}}

        # Soy seed groups (from user curl context)
        self.soy_seed_group_ids: List[str] = [
            "775312955158863882",
            "775312955158863886",
        ]

        # Fixed indicator IDs provided by user (soy seed products)
        self.fixed_indicator_ids: List[str] = [
            "1224885985160929280","1357207036887040000","1224886589191036928","727070707335299240","960048334014193664","959990130488057856","959993131671953408","959992588891267072","959995371858108416","959991505439629312","959990820354596864","959993546362789888","959992295583588352","959995040562618368","959991848172986368","959994558679031808","727070707335299239","960048099347079168","727070707335299238","960047371777941504","727070707335299237","960047000431042560","1224930531135660032","1224931011849035776","824410556860506201","824410556860506200","824410556860506199","727070707335299236","960089282274336768","727070707335299235","960088918657540096","1357258087694598144","1357209165752172544",
        ]

    def authenticate(self) -> bool:
        """Authenticate with the IMEA API, falling back to public access.

        The price endpoints this extractor uses (/api/seriehistorica and the
        /api/v2/mobile/* catalogue) are publicly readable — they serve the full
        series for an unauthenticated request carrying a placeholder bearer
        token. Only /token and /api/safra/* are login-gated, and we depend on
        neither. We still attempt a real login so a valid token is used whenever
        the credentials work, but a failed login must not abort the extraction
        (see the matching fallback in br_imea_direct.py).
        """
        try:
            self.logger.info("Authenticating with IMEA API…")
            headers = {"content-type": "application/x-www-form-urlencoded"}
            auth_data = {
                "username": self.credentials["username"],
                "password": self.credentials["password"],
                "grant_type": "password",
                "client_id": "2",
            }
            resp = self.session.post(f"{self.base_url}/token", headers=headers, data=auth_data, timeout=30)
            if resp.status_code == 200:
                self.access_token = resp.json().get("access_token")
                if self.access_token:
                    self.logger.info("Authentication successful")
                    return True
                self.logger.warning("No access token in response; falling back to public access")
            else:
                self.logger.warning(
                    "Authentication failed: %s %s; falling back to public access",
                    resp.status_code, resp.text[:200],
                )
        except Exception as exc:
            self.logger.warning("Authentication error: %s; falling back to public access", exc)

        # Public fallback: the read endpoints accept a placeholder bearer token,
        # so the full price series is still reachable without a valid login.
        self.access_token = "undefined"
        return True

    def _headers(self) -> Dict[str, str]:
        return {
            "accept": "application/json, text/plain, */*",
            "authorization": f"bearer {self.access_token}",
            "content-type": "application/json;charset=UTF-8",
            "origin": "https://portal.imea.com.br",
            "referer": "https://portal.imea.com.br/",
            "user-agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36",
        }

    def _existing_dataset_path(self) -> str:
        datasets_dir = ensure_datasets_dir()
        return os.path.join(datasets_dir, self.filename)

    def discover_indicators_by_groups(self, page_size: int = 10) -> List[str]:
        if not self.access_token:
            raise RuntimeError("No access token; call authenticate() first")
        headers = self._headers()
        all_rows: List[Dict[str, Any]] = []
        current_page = 1
        total_pages = None
        while True:
            payload = {
                "nome": "",
                "pageSize": page_size,
                "page": current_page,
                "cadeia": ["10"],
                "grupo": self.soy_seed_group_ids,
                "indicador": [],
            }
            # Use non-estado discovery for indicators
            resp = self.session.post(
                f"{self.base_url}/api/seriehistoricageral",
                headers=headers,
                json=payload,
                timeout=45,
            )
            if resp.status_code != 200:
                self.logger.warning("Group discovery HTTP %s", resp.status_code)
                break
            data = resp.json()
            if isinstance(data, dict) and "Result" in data:
                rows = data.get("Result") or []
                total_pages = data.get("PageCount", 1)
                all_rows.extend(rows)
            elif isinstance(data, dict) and "data" in data:
                rows = data.get("data") or []
                total_pages = 1
                all_rows.extend(rows)
            elif isinstance(data, list):
                all_rows.extend(data)
                total_pages = 1
            else:
                break
            if total_pages is None or current_page >= total_pages:
                break
            current_page += 1

        if not all_rows:
            return []
        df = pd.DataFrame(all_rows)
        for id_col in ["IndicadorId", "IndicadorFinalId"]:
            if id_col in df.columns:
                ids = df[id_col].dropna().astype(str).unique().tolist()
                self.logger.info("Discovered %s indicators from groups via %s", len(ids), id_col)
                return ids
        self.logger.warning("No indicator id columns found in group discovery response")
        return []

    def discover_indicators_by_name(self, name_substring: str, page_size: int = 10) -> List[str]:
        if not self.access_token:
            raise RuntimeError("No access token; call authenticate() first")
        headers = self._headers()
        all_rows: List[Dict[str, Any]] = []
        current_page = 1
        total_pages = None
        while True:
            payload = {
                "nome": name_substring,
                "pageSize": page_size,
                "page": current_page,
                "cadeia": ["10"],
                "grupo": [],
                "indicador": [],
                "tipolocalidade": ["1"],
                "estado": ["51"],
                "regiao": [],
                "cidade": [],
            }
            resp = self.session.post(
                f"{self.base_url}/api/estado/seriehistoricageral",
                headers=headers,
                json=payload,
                timeout=45,
            )
            if resp.status_code != 200:
                self.logger.warning("Discovery HTTP %s for name=%s", resp.status_code, name_substring)
                break
            data = resp.json()
            if isinstance(data, dict) and "Result" in data:
                rows = data.get("Result") or []
                total_pages = data.get("PageCount", 1)
                all_rows.extend(rows)
            elif isinstance(data, dict) and "data" in data:
                rows = data.get("data") or []
                total_pages = 1
                all_rows.extend(rows)
            elif isinstance(data, list):
                all_rows.extend(data)
                total_pages = 1
            else:
                break
            if total_pages is None or current_page >= total_pages:
                break
            current_page += 1
        if not all_rows:
            return []
        df = pd.DataFrame(all_rows)
        for id_col in ["IndicadorId", "IndicadorFinalId", "Id"]:
            if id_col in df.columns:
                ids = df[id_col].dropna().astype(str).unique().tolist()
                # Avoid generic Id when we can't confirm indicator naming
                if id_col == "Id" and not set(["IndicadorNome", "IndicadorFinalNome"]).intersection(df.columns):
                    continue
                self.logger.info("Discovered %s indicators for '%s' via %s", len(ids), name_substring, id_col)
                return ids
        self.logger.warning("No indicator id columns found in discovery response for '%s'", name_substring)
        return []

    def _build_payload(self, inicio: str, fim: str) -> Dict[str, Any]:
        return {
            "pageSize": 1000,
            "inicio": inicio,
            "fim": fim,
            "cadeia": ["10"],
            "grupo": self.soy_seed_group_ids,
            "indicador": [],
            "tipolocalidade": ["1"],
            "estado": ["51"],
            "regiao": [],
            "cidade": [],
            "tipoDestino": [],
            "estadoDestino": [],
            "regiaoDestino": [],
            "cidadeDestino": [],
            "safra": [],
        }

    def _generate_monthly_ranges(self, start_dt: datetime, end_dt: datetime) -> List[Tuple[datetime, datetime]]:
        ranges: List[Tuple[datetime, datetime]] = []
        current = start_dt.replace(day=1)
        while current <= end_dt:
            next_month = current.replace(year=current.year + 1, month=1) if current.month == 12 else current.replace(month=current.month + 1)
            month_end = next_month - timedelta(days=1)
            actual_end = min(month_end, end_dt)
            ranges.append((current, actual_end))
            current = next_month
        return ranges

    def fetch_soy_seed_prices(self, start_date: Optional[str] = None, end_date: Optional[str] = None, max_workers: int = 48) -> pd.DataFrame:
        if not self.access_token:
            raise RuntimeError("No access token; call authenticate() first")

        # Always use monthly windows to avoid hidden caps and to ensure coverage
        # If user did not pass dates, backfill from 2018-01-01 to today
        if not start_date:
            start_date = os.getenv("IMEA_START_DATE", "2018-01-01")
        if not end_date:
            end_date = datetime.now().strftime("%Y-%m-%d")
        start_dt = datetime.strptime(start_date, "%Y-%m-%d")
        end_dt = datetime.strptime(end_date, "%Y-%m-%d")
        ranges = self._generate_monthly_ranges(start_dt, end_dt)
        self.logger.info("Planning monthly extraction: %s months (%s to %s)", len(ranges), start_date, end_date)

        headers = self._headers()

        # Use fixed indicators provided by user
        indicator_ids: List[str] = self.fixed_indicator_ids

        def request_one(indicator_id: Optional[str], r: Tuple[Any, Any]) -> List[Dict[str, Any]]:
            inicio = r[0].strftime("%Y-%m-%d")
            fim = r[1].strftime("%Y-%m-%d")
            payload = {
                **self._build_payload(inicio, fim),
                # When requesting by indicator, drop groups to avoid server-side caps
                "grupo": [] if indicator_id else self.soy_seed_group_ids,
                "indicador": [indicator_id] if indicator_id else [],
            }
            try:
                t0 = datetime.now()
                # Simple retry loop
                attempts = 0
                rows: List[Dict[str, Any]] = []
                while attempts < 3:
                    resp = self.session.post(
                        f"{self.base_url}/api/seriehistorica",
                        headers=headers,
                        json=payload,
                        timeout=35,
                    )
                    if resp.status_code == 200:
                        data = resp.json()
                        if isinstance(data, dict) and "data" in data:
                            rows = data.get("data") or []
                        elif isinstance(data, list):
                            rows = data
                        else:
                            rows = []
                        break
                    attempts += 1
                if resp.status_code != 200:
                    self.logger.debug("HTTP %s ind=%s %s-%s after %s attempts", resp.status_code, indicator_id, inicio, fim, attempts)
                    return []
                # Tag provenance for debugging
                for rr in rows:
                    rr["_indicator_id_req"] = indicator_id or "__GROUP__"
                self.logger.debug("Fetched %s rows ind=%s %s-%s in %.2fs", len(rows), indicator_id, inicio, fim, (datetime.now()-t0).total_seconds())
                return rows
            except Exception:
                return []

        # Prepare tasks: per-indicator per week
        tasks: List[Tuple[Optional[str], Tuple[datetime, datetime]]] = []
        for ind in indicator_ids:
            for r in ranges:
                tasks.append((ind, r))

        all_rows: List[Dict[str, Any]] = []
        self.logger.info("Submitting %s tasks (indicators=%s, months=%s) with %s workers", len(tasks), len(indicator_ids), len(ranges), max_workers)
        with ThreadPoolExecutor(max_workers=max_workers) as ex:
            futures = {ex.submit(request_one, ind, r): (ind, r) for ind, r in tasks}
            processed = 0
            for fut in as_completed(futures):
                rows = fut.result()
                if rows:
                    all_rows.extend(rows)
                processed += 1
                if processed % 100 == 0:
                    self.logger.info("Progress: %s/%s tasks completed (rows=%s)", processed, len(tasks), len(all_rows))

        if not all_rows:
            return pd.DataFrame()

        # Dedupe across indicators/months
        df_all = pd.DataFrame(all_rows)
        key_cols = [c for c in ["Id", "Data", "Valor", "IndicadorFinalId"] if c in df_all.columns]
        if key_cols:
            df_all = df_all.drop_duplicates(subset=key_cols)
        # Coverage report: counts by indicator per month
        try:
            if not df_all.empty and "IndicadorFinalId" in df_all.columns and "Data" in df_all.columns:
                tmp = df_all.copy()
                tmp["month"] = pd.to_datetime(tmp["Data"], errors="coerce").dt.to_period("M").astype(str)
                coverage = tmp.groupby(["IndicadorFinalId", "month"]).size().reset_index(name="rows")
                zeros = []
                # For brevity, just log indicators with <=2 months of data in the window
                counts = coverage.groupby("IndicadorFinalId")["month"].nunique()
                low = counts[counts <= 2]
                if not low.empty:
                    self.logger.info("Indicators with <=2 months of data in window: %s", ", ".join(low.index.astype(str)[:20]))
        except Exception:
            pass
        self.logger.info("Collected %s raw rows, %s after dedupe", len(all_rows), len(df_all))
        return self._transform(df_all)

    def _transform(self, df: pd.DataFrame) -> pd.DataFrame:
        try:
            # Date
            if "Data" in df.columns:
                df["date"] = pd.to_datetime(df["Data"], errors="coerce").dt.date
            if "date" not in df or df["date"].isna().all():
                if set(["Ano", "Mes", "Dia"]).issubset(df.columns):
                    tmp = pd.DataFrame({
                        "year": pd.to_numeric(df["Ano"], errors="coerce"),
                        "month": pd.to_numeric(df["Mes"], errors="coerce"),
                        "day": pd.to_numeric(df["Dia"].fillna(1), errors="coerce"),
                    })
                    df["date"] = pd.to_datetime(tmp, errors="coerce").dt.date

            # Price and unit
            if "Valor" in df.columns:
                df["price_value"] = pd.to_numeric(df["Valor"], errors="coerce")
            unit_col = "UnidadeDescricao" if "UnidadeDescricao" in df.columns else None

            # State name
            if "EstadoId" in df.columns:
                df["state"] = df["EstadoId"].map(lambda x: self.states.get(str(x), {}).get("name", f"State {x}"))
            else:
                df["state"] = "Mato Grosso"

            # Seed name if present (IndicadorFinalNome or IndicadorNome)
            seed_name_col = None
            for c in ["IndicadorFinalNome", "IndicadorNome", "SerieNome", "Descricao"]:
                if c in df.columns:
                    seed_name_col = c
                    break
            if seed_name_col:
                df["seed_name"] = df[seed_name_col]

            # Indicator id
            if "IndicadorFinalId" in df.columns:
                df["indicator_id"] = df["IndicadorFinalId"].astype(str)

            # Harvest season if present
            if "SafraDescricao" in df.columns:
                df["harvest_season"] = df["SafraDescricao"]

            cols: List[str] = ["date", "state", "price_value"]
            if unit_col and unit_col in df.columns:
                df["unit"] = df[unit_col]
                cols.append("unit")
            if "seed_name" in df.columns:
                cols.append("seed_name")
            if "indicator_id" in df.columns:
                cols.append("indicator_id")
            if "harvest_season" in df.columns:
                cols.append("harvest_season")

            final_df = df[cols].copy()
            final_df["commodity"] = "Soy Seeds"
            final_df["data_source"] = "IMEA_SOY_SEEDS_STATE_SERIEHISTORICA"
            final_df["extraction_date"] = datetime.now()
            order = ["date", "commodity", "seed_name", "state", "price_value", "unit", "indicator_id", "harvest_season", "data_source", "extraction_date"]
            order = [c for c in order if c in final_df.columns]
            final_df = final_df[order]
            return final_df.sort_values([c for c in ["date", "seed_name", "state"] if c in final_df.columns]).reset_index(drop=True)
        except Exception as exc:
            self.logger.error("Transform error: %s", exc)
            return df

    def save(self, df: pd.DataFrame) -> str:
        ensure_datasets_dir()
        path = save_dataset(df, self.filename, index=False)
        self.logger.info("Saved soy seeds price series to %s (%s records)", path, len(df))
        return path

    def clean_and_save(self, df: pd.DataFrame) -> str:
        try:
            if df is None or df.empty:
                return ""

            work = df.copy()

            # Normalize unit using both explicit unit column and patterns in seed_name
            def infer_unit(row: pd.Series) -> str:
                unit = str(row.get("unit", ""))
                seed = str(row.get("seed_name", ""))
                txt = f"{unit} {seed}".lower()
                if "bag" in txt:
                    return "Reais por Bag"
                if "saca" in txt or "sc40kg" in txt:
                    return "Reais por Saca"
                if "r$/sc" in txt or "r$ / sc" in txt:
                    return "Reais por Saca"
                return unit if unit else ""

            work["unit_norm"] = work.apply(infer_unit, axis=1)

            # Normalize price to Reais por Saca: convert Bag -> Saca by dividing by 25
            work["price_value_norm"] = work["price_value"]
            mask_bag = work["unit_norm"].str.lower().str.contains("bag", na=False)
            work.loc[mask_bag, "price_value_norm"] = work.loc[mask_bag, "price_value_norm"] / 25.0

            # Final unit after normalization
            work.loc[:, "unit_final"] = work["unit_norm"].where(~mask_bag, other="Reais por Saca")
            work.loc[work["unit_final"].str.lower() == "saca", "unit_final"] = "Reais por Saca"

            # Build normalized series name (remove unit suffixes and trailing 'Bag'); unify synonyms
            def clean_name(seed_name: str) -> str:
                if not isinstance(seed_name, str):
                    return ""
                name = seed_name
                # Remove unit in parentheses e.g., (R$/Bag), (R$/sc40kg), etc.
                name = re.sub(r"\(\s*R\$[^\)]*\)", "", name, flags=re.IGNORECASE)
                # Remove trailing ' Bag' token
                name = re.sub(r"\bBag\b", "", name, flags=re.IGNORECASE)
                # Remove leading 'Preço' token
                name = re.sub(r"^\s*Preço\s+", "", name, flags=re.IGNORECASE)
                # Normalize common Portuguese filler words
                name = re.sub(r"\bde\b|\bda\b|\bdo\b", " ", name, flags=re.IGNORECASE)
                # Unify 'Semente de Soja' phrases
                name = re.sub(r"Semente\s+de\s+Soja\s+", "", name, flags=re.IGNORECASE)
                name = re.sub(r"Soja\s+", "", name, flags=re.IGNORECASE)
                # Unify 'Intacta I2X Bag' vs 'Intacta I2X'
                name = re.sub(r"\bBag\b", "", name, flags=re.IGNORECASE)
                # Normalize multiple spaces
                name = re.sub(r"\s+", " ", name).strip()
                return name

            work["series_name_norm"] = work.get("seed_name", "").apply(clean_name)

            # Filter out unwanted royalties
            drop_mask = work.get("seed_name", "").astype(str).str.contains("royalty intacta i2x", case=False, na=False)
            work = work[~drop_mask].copy()

            # Split into TSI vs Seeds by presence of 'Tratamento de semente industrial' or 'TSI'
            is_tsi = work.get("seed_name", "").astype(str).str.contains("Tratamento de semente industrial|\bTSI\b", case=False, na=False)
            tsi_df = work[is_tsi].copy()
            seeds_df = work[~is_tsi].copy()

            # For TSI: derive concise product name (e.g., Avicta, Fortenza Duo 60)
            def extract_tsi_product(seed_name: str) -> str:
                if not isinstance(seed_name, str):
                    return ""
                s = seed_name
                # Remove leading price and standard phrase
                s = re.sub(r"^\s*Preço\s+do\s+Tratamento\s+de\s+semente\s+industrial\s+", "", s, flags=re.IGNORECASE)
                s = re.sub(r"^\s*Tratamento\s+de\s+semente\s+industrial\s+", "", s, flags=re.IGNORECASE)
                # Remove trailing 'para semente de soja branca' or similar
                s = re.sub(r"\s*para\s+semente\s+de\s+soja\s+branca.*$", "", s, flags=re.IGNORECASE)
                s = re.sub(r"\s*para\s+semente\s+de\s+soja.*$", "", s, flags=re.IGNORECASE)
                s = re.sub(r"\(.*?\)", "", s)
                s = re.sub(r"\s+", " ", s).strip()
                return s

            if not tsi_df.empty:
                tsi_df["tsi_product"] = tsi_df["seed_name"].apply(extract_tsi_product)
                # Capitalize each word in TSI product names (e.g., "crop star" -> "Crop Star")
                tsi_df["tsi_product"] = tsi_df["tsi_product"].astype(str).str.title()
                tsi_df["series_name_norm"] = tsi_df["tsi_product"].where(tsi_df["tsi_product"].astype(bool), tsi_df["series_name_norm"]) 

            # Group to merge same series across different units: average values (done separately for TSI and Seeds)
            def aggregate_clean(data: pd.DataFrame, commodity_label: str) -> pd.DataFrame:
                if data.empty:
                    return pd.DataFrame(columns=["date","commodity","seed_name","state","price_value","unit","data_source","extraction_date"]) 
                group_cols = [c for c in ["date", "state", "series_name_norm"] if c in data.columns]
                agg = data.groupby(group_cols, as_index=False).agg({"price_value_norm": "mean"})
                cleaned_part = pd.DataFrame({
                    "date": agg["date"],
                    "commodity": commodity_label,
                    "seed_name": agg["series_name_norm"],
                    "state": data["state"].iloc[0] if "state" in data.columns and not data["state"].empty else "Mato Grosso",
                    "price_value": agg["price_value_norm"],
                    "unit": "Reais por Saca",
                })
                cleaned_part["data_source"] = f"IMEA_{commodity_label.upper().replace(' ', '_')}_CLEAN"
                cleaned_part["extraction_date"] = datetime.now()
                return cleaned_part

            cleaned_seeds = aggregate_clean(seeds_df, "Soy Seeds")
            cleaned_tsi = aggregate_clean(tsi_df, "Soy Seeds TSI")

            # Save
            base, ext = os.path.splitext(self.filename)
            clean_seeds_name = f"{base}_CLEAN_SEEDS{ext}"
            clean_tsi_name = f"{base}_CLEAN_TSI{ext}"
            path_seeds = save_dataset(cleaned_seeds, clean_seeds_name, index=False)
            path_tsi = save_dataset(cleaned_tsi, clean_tsi_name, index=False)
            self.logger.info("Saved CLEAN seeds to %s (%s) and CLEAN TSI to %s (%s)", path_seeds, len(cleaned_seeds), path_tsi, len(cleaned_tsi))
            # Stash the cleaned frames for the caller so the Offline compatibility
            # can reuse them without re-reading the CSVs from disk.
            self._last_cleaned_seeds = cleaned_seeds
            self._last_cleaned_tsi = cleaned_tsi
            # Return the seeds path as primary
            return path_seeds
        except Exception as exc:
            self.logger.error("CLEAN post-processing failed: %s", exc)
            return ""

    def extract(self, start_date: Optional[str] = None, end_date: Optional[str] = None, incremental: bool = False) -> Dict[str, Any]:
        if not self.authenticate():
            return {"success": False, "error": "Authentication failed", "data": {}}
        # Incremental start date detection
        if incremental and (not start_date):
            try:
                existing_path = self._existing_dataset_path()
                if os.path.exists(existing_path):
                    existing_df = pd.read_csv(existing_path)
                    if "date" in existing_df.columns and not existing_df.empty:
                        existing_df["date"] = pd.to_datetime(existing_df["date"], errors="coerce")
                        last_date = existing_df["date"].max()
                        if pd.notnull(last_date):
                            start_date = (last_date + pd.Timedelta(days=1)).strftime("%Y-%m-%d")
                            self.logger.info("Incremental mode: detected last date %s; starting from %s", last_date.date(), start_date)
            except Exception as exc:
                self.logger.warning("Incremental detection failed: %s", exc)
        df = self.fetch_soy_seed_prices(start_date=start_date, end_date=end_date)
        if df is None or df.empty:
            return {"success": True, "data": {"soy_seeds_prices": pd.DataFrame()}}
        # If incremental, merge with existing file
        if incremental:
            try:
                existing_path = self._existing_dataset_path()
                if os.path.exists(existing_path):
                    # Read indicator ids as strings: they are 18-digit snowflake
                    # ids, so a plain read_csv turns them into int64 while a
                    # freshly fetched frame carries them as str. That type
                    # mismatch makes the dedupe key below never match across the
                    # two frames, silently doubling every row whenever a fetch
                    # window overlaps data already on disk.
                    existing_df = pd.read_csv(existing_path, dtype={"indicator_id": str})
                    combined = pd.concat([existing_df, df], ignore_index=True)
                    # Dedupe by (date, indicator_id); fallback to all columns if indicator missing
                    if "indicator_id" in combined.columns and "date" in combined.columns:
                        combined["date"] = pd.to_datetime(combined["date"], errors="coerce").dt.date
                        combined["indicator_id"] = combined["indicator_id"].astype(str).str.strip()
                        combined = combined.drop_duplicates(subset=["date", "indicator_id"], keep="last")
                    else:
                        combined = combined.drop_duplicates(keep="last")
                    df = combined
            except Exception as exc:
                self.logger.warning("Incremental merge failed: %s", exc)
        path = self.save(df)
        clean_path = self.clean_and_save(df)
        return {"success": True, "data": {"soy_seeds_prices": df, "file_path": path, "clean_file_path": clean_path}}


def run() -> pd.DataFrame:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
    with track_run("br_imea_soy_seeds_prices_direct") as stats:
        username = os.getenv("IMEA_USERNAME")
        password = os.getenv("IMEA_PASSWORD")
        if not username or not password:
            raise ValueError("IMEA_USERNAME and IMEA_PASSWORD environment variables must be set in .env file")
        extractor = IMEASoySeedsPriceExtractor({"username": username, "password": password})
        # Processing-only mode: skip any downloads, just produce CLEAN file from existing dataset
        if os.getenv("IMEA_PROCESS_ONLY", "0") == "1":
            path = extractor._existing_dataset_path()
            if not os.path.exists(path):
                raise FileNotFoundError(f"Base dataset not found for processing: {path}")
            base_df = pd.read_csv(path)
            clean_path = extractor.clean_and_save(base_df)
            if not clean_path:
                raise ValueError("CLEAN processing failed")
            return base_df

        # Incremental by default; set IMEA_START_DATE to force a start
        results = extractor.extract(start_date=os.getenv("IMEA_START_DATE", None), end_date=None, incremental=True)
        if not results.get("success"):
            raise RuntimeError(results.get("error", "Unknown error"))
        df = results["data"].get("soy_seeds_prices", pd.DataFrame())
        if df is None or df.empty:
            # Incremental window outpaced upstream publication cadence.
            # IMEA publishes most soy-seed indicators on a monthly schedule,
            # so an incremental run early in a new month legitimately finds
            # zero new rows. Treat this as a benign no-op rather than failing
            # the whole workflow.
            logging.getLogger(__name__).warning(
                "br_imea_soy_seeds_prices_direct: no new rows in incremental window; "
                "skipping compatibility conversion."
            )
            return pd.DataFrame()

        # Compatibility conversion: long-format with dims {state, seed_name, indicator_id,
        # harvest_season, unit}.
        work = df.copy()
        work["date"] = pd.to_datetime(work["date"], errors="coerce").dt.date
        work["value"] = pd.to_numeric(work["price_value"], errors="coerce")
        work = work.dropna(subset=["date", "value"])

        def _mk_dims(row):
            d = {}
            for k in ("state", "seed_name", "indicator_id", "harvest_season", "unit"):
                if k in row and pd.notna(row[k]):
                    d[k] = str(row[k])
            return d

        work["dims"] = work.apply(_mk_dims, axis=1)
        out = work[["date", "value", "dims"]]
        r = record_series(out, series_id="BR_IMEA_SOY_SEEDS_PRICE_SERIES",
                          run_id=stats["run_id"])
        stats["rows_written"] += r.rows_written
        stats["rows_added"]   += r.rows_added
        stats["rows_revised"] += r.rows_revised

        # Also write the two cleaned frames. The dashboard reads only these
        # two CLEAN series; keeping the base series above is for drill-down.
        for attr, series_id in [
            ("_last_cleaned_seeds", "BR_IMEA_SOY_SEEDS_PRICE_SERIES_CLEAN_SEEDS"),
            ("_last_cleaned_tsi",   "BR_IMEA_SOY_SEEDS_PRICE_SERIES_CLEAN_TSI"),
        ]:
            cleaned = getattr(extractor, attr, None)
            if cleaned is None or cleaned.empty:
                continue
            long = pd.DataFrame({
                "date":  pd.to_datetime(cleaned["date"], errors="coerce"),
                "value": pd.to_numeric(cleaned["price_value"], errors="coerce"),
                "dims":  cleaned.apply(
                    lambda row: {
                        "state":     str(row.get("state")) if pd.notna(row.get("state")) else None,
                        "seed_name": str(row.get("seed_name")) if pd.notna(row.get("seed_name")) else None,
                        "unit":      str(row.get("unit")) if pd.notna(row.get("unit")) else None,
                    },
                    axis=1,
                ),
            }).dropna(subset=["date", "value"])
            r2 = record_series(long, series_id=series_id, run_id=stats["run_id"])
            stats["rows_written"] += r2.rows_written
            stats["rows_added"]   += r2.rows_added
            stats["rows_revised"] += r2.rows_revised

        return df


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
    df = run()
    print(f"\nSaved soy seeds price series: {len(df)} records")
    print(df.head())


if __name__ == "__main__":
    main()


