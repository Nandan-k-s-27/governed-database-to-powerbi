"""SQL Server native CDC (LSN) and Change Tracking connector."""

from __future__ import annotations

import json
from typing import Any

from src.config.control_plane import utc_now_iso
from src.connectors.base_connector import DiscoveredTable
from src.connectors.sqlserver_connector import SQLServerConnector
from .base_cdc import (
    BaseCDCConnector,
    CDCBatchFetch,
    CDCEvent,
    CDCOperation,
    SourceLogExpiredError,
    expand_pk_change_events,
    make_event_id,
)

# SQL Server cdc.fn_cdc_get_all_changes_* __$operation codes
_OP_MAP: dict[int, str] = {1: "DELETE", 2: "INSERT", 3: "UPDATE_BEFORE", 4: "UPDATE_AFTER"}


def lsn_to_hex(lsn: bytes | str) -> str:
    if isinstance(lsn, str):
        return lsn.lower().removeprefix("0x")
    return lsn.hex()


def hex_to_lsn_literal(hex_str: str) -> str:
    cleaned = hex_str.strip().lower().removeprefix("0x")
    if not cleaned or not all(c in "0123456789abcdef" for c in cleaned):
        raise ValueError(f"Invalid SQL Server LSN hex: {hex_str!r}")
    return f"0x{cleaned}"


def _parse_cdc_cursor(position: str) -> tuple[str, str | None]:
    """Parse SQL Server CDC cursor 'lsn' or composite 'lsn:seqval'."""
    raw = position.strip()
    if ":" in raw:
        lsn_part, seq_part = raw.split(":", 1)
        return (lsn_to_hex(lsn_part.strip()), lsn_to_hex(seq_part.strip()))
    return (lsn_to_hex(raw), None)


def _parse_ct_cursor(position: str) -> tuple[int, dict[str, Any] | None]:
    """Parse SQL Server Change Tracking cursor 'version' or composite 'version:{pk_json}'."""
    raw = position.strip()
    if ":" in raw:
        ver_part, pk_part = raw.split(":", 1)
        pk_obj = json.loads(pk_part.strip())
        if not isinstance(pk_obj, dict):
            raise ValueError(f"Invalid SQL Server CT cursor PK payload: {position!r}")
        return (int(ver_part.strip()), pk_obj)
    return (int(raw), None)


class SQLServerCDCConnector(BaseCDCConnector):
    """Extracts changes using SQL Server CDC LSNs (or Change Tracking when configured)."""

    is_native_log_cdc = True

    def __init__(self, db_connector: SQLServerConnector, connector_id: str | None = None) -> None:
        self.db = db_connector
        self.connector_id = connector_id or f"sqlserver_cdc::{db_connector.config.connection_id}"

    def position_sort_key(self, position: str) -> tuple:
        raw = position.strip()
        if ":" in raw:
            lsn_part, right_part = raw.split(":", 1)
            lsn_clean = lsn_part.strip().lower().removeprefix("0x")
            right_clean = right_part.strip()
            if right_clean.startswith("{"):
                return (0, int(lsn_clean, 16) if lsn_clean else 0, 0, right_clean)
            seq_clean = right_clean.lower().removeprefix("0x")
            return (0, int(lsn_clean, 16) if lsn_clean else 0, int(seq_clean, 16) if seq_clean else -1)
        cleaned = raw.lower().removeprefix("0x")
        return (0, int(cleaned, 16) if cleaned else 0, -1)

    def capture_current_position(self) -> str:
        rows = self.db.execute_read_only("SELECT sys.fn_cdc_get_max_lsn() AS max_lsn")
        if not rows or rows[0].get("max_lsn") is None:
            return "00000000000000000000"
        return lsn_to_hex(rows[0]["max_lsn"])

    def check_log_retention(self, table: DiscoveredTable, last_position: str) -> bool:
        if table.cdc_capability.mechanism == "sqlserver_change_tracking":
            rows = self.db.execute_read_only(
                "SELECT CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID(:obj)) AS min_ver",
                {"obj": f"{table.schema_name}.{table.table_name}"},
            )
            min_ver = rows[0].get("min_ver") if rows else None
            if min_ver is None:
                return False
            last_ver, last_pk = _parse_ct_cursor(last_position)
            required_ver = (last_ver - 1) if (last_pk is not None and last_ver > 0) else last_ver
            return required_ver >= int(min_ver)

        capture_instance = table.cdc_capability.details.get("capture_instance")
        if not capture_instance:
            return False
        rows = self.db.execute_read_only(
            "SELECT sys.fn_cdc_get_min_lsn(:ci) AS min_lsn",
            {"ci": capture_instance},
        )
        if not rows or rows[0].get("min_lsn") is None:
            return False
        min_lsn = lsn_to_hex(rows[0]["min_lsn"])
        last_lsn, _ = _parse_cdc_cursor(last_position)
        return self.position_sort_key(last_lsn) >= self.position_sort_key(min_lsn)

    def extract_changes(
        self,
        table: DiscoveredTable,
        from_position: str | None,
        batch_size: int = 5_000,
    ) -> CDCBatchFetch:
        if from_position and not self.check_log_retention(table, from_position):
            raise SourceLogExpiredError(
                f"SQL Server CDC/CT retention expired for '{table.table_name}' at position {from_position}."
            )

        if table.cdc_capability.mechanism == "sqlserver_change_tracking":
            return self._extract_change_tracking(table, from_position, batch_size)

        capture_instance = table.cdc_capability.details.get("capture_instance")
        if not capture_instance:
            raise ValueError(f"Missing capture_instance for SQL Server CDC table '{table.table_name}'.")

        to_lsn = self.capture_current_position()
        if not from_position:
            return CDCBatchFetch(events=[], start_position=to_lsn, end_position=to_lsn)
        from_lsn, from_seqval = _parse_cdc_cursor(from_position)
        to_key = self.position_sort_key(to_lsn)
        from_lsn_key = self.position_sort_key(from_lsn)
        if from_seqval is None and to_key <= from_lsn_key:
            return CDCBatchFetch(events=[], start_position=from_position, end_position=from_position)
        if from_seqval is not None and to_key < from_lsn_key:
            return CDCBatchFetch(events=[], start_position=from_position, end_position=from_position)

        from_hex = hex_to_lsn_literal(from_lsn)
        to_hex = hex_to_lsn_literal(to_lsn)
        safe_ci = capture_instance.replace("]", "]]")
        if from_seqval is not None:
            seq_hex = hex_to_lsn_literal(from_seqval)
            where_sql = f"WHERE __$start_lsn > {from_hex} OR (__$start_lsn = {from_hex} AND __$seqval > {seq_hex})"
        else:
            where_sql = f"WHERE __$start_lsn > {from_hex}"

        rows = self.db.execute_read_only(
            f"""
            SELECT TOP ({int(batch_size)}) *
            FROM cdc.fn_cdc_get_all_changes_{safe_ci}({from_hex}, {to_hex}, 'all update old')
            {where_sql}
            ORDER BY __$start_lsn ASC, __$seqval ASC, __$operation ASC
            """
        )
        raw_full = len(rows) >= batch_size

        # Never split an UPDATE_BEFORE (3) + UPDATE_AFTER (4) pair across batch boundaries.
        if rows and int(rows[-1]["__$operation"]) == 3:
            last_lsn_hex = hex_to_lsn_literal(lsn_to_hex(rows[-1]["__$start_lsn"]))
            last_seq_hex = hex_to_lsn_literal(lsn_to_hex(rows[-1]["__$seqval"]))
            after_rows = self.db.execute_read_only(
                f"""
                SELECT *
                FROM cdc.fn_cdc_get_all_changes_{safe_ci}({last_lsn_hex}, {last_lsn_hex}, 'all update old')
                WHERE __$start_lsn = {last_lsn_hex} AND __$seqval = {last_seq_hex} AND __$operation = 4
                """
            )
            if not after_rows:
                raise RuntimeError(
                    f"Missing UPDATE_AFTER row for SQL Server CDC pair "
                    f"lsn={last_lsn_hex}, seqval={last_seq_hex} on '{table.table_name}'."
                )
            rows = list(rows) + list(after_rows)

        # Pair UPDATE_BEFORE (3) + UPDATE_AFTER (4) sharing __$seqval into single UPDATE event
        events = self._convert_cdc_rows(table, rows)
        if raw_full and rows:
            last_lsn = lsn_to_hex(rows[-1]["__$start_lsn"])
            last_seqval = lsn_to_hex(rows[-1]["__$seqval"])
            end_pos = f"{last_lsn}:{last_seqval}"
        else:
            end_pos = to_lsn
        return CDCBatchFetch(
            events=events,
            start_position=from_position,
            end_position=end_pos,
            has_more=raw_full,
        )

    def _convert_cdc_rows(self, table: DiscoveredTable, rows: list[dict[str, Any]]) -> list[CDCEvent]:
        table_id = f"{self.db.config.connection_id}::{table.table_id}"
        events: list[CDCEvent] = []
        pending_before: dict[str, dict[str, Any]] = {}

        for row in rows:
            op_code = int(row["__$operation"])
            op_name = _OP_MAP.get(op_code)
            if op_name is None:
                continue
            lsn = lsn_to_hex(row["__$start_lsn"])
            seqval = lsn_to_hex(row["__$seqval"])
            payload = {k: v for k, v in row.items() if not k.startswith("__$")}
            pk = {k: payload.get(k) for k in table.primary_keys} if table.primary_keys else payload

            if op_name == "UPDATE_BEFORE":
                pending_before[seqval] = payload
                continue

            if op_name == "UPDATE_AFTER":
                before = pending_before.pop(seqval, None)
                op: CDCOperation = "UPDATE"
                after = payload
            elif op_name == "INSERT":
                before, after, op = None, payload, "INSERT"
            else:
                before, after, op = payload, None, "DELETE"

            event_pos = f"{lsn}:{seqval}"
            events.append(
                CDCEvent(
                    event_id=make_event_id(
                        tenant_id=self.db.config.tenant_id,
                        connection_id=self.db.config.connection_id,
                        table_id=table_id,
                        source_position=lsn,
                        source_tx_id=seqval,
                        sequence_number=0,
                        operation=op,
                        primary_key=pk,
                    ),
                    tenant_id=self.db.config.tenant_id,
                    database_id=self.db.config.database_name,
                    connection_id=self.db.config.connection_id,
                    table_name=table.table_name,
                    table_id=table_id,
                    primary_key=pk,
                    operation=op,
                    before_image=before,
                    after_image=after,
                    source_tx_id=seqval,
                    source_position=event_pos,
                    event_timestamp=utc_now_iso(),
                    sequence_number=0,
                )
            )
        if pending_before:
            unmatched = sorted(pending_before.keys())
            raise ValueError(
                f"Unpaired SQL Server CDC UPDATE_BEFORE row(s) without UPDATE_AFTER on "
                f"'{table.table_name}': {unmatched}"
            )
        return expand_pk_change_events(events, table.primary_keys)

    def _extract_change_tracking(
        self,
        table: DiscoveredTable,
        from_position: str | None,
        batch_size: int,
    ) -> CDCBatchFetch:
        ver_rows = self.db.execute_read_only("SELECT CHANGE_TRACKING_CURRENT_VERSION() AS cur_ver")
        cur_ver = str(ver_rows[0]["cur_ver"]) if ver_rows else "0"
        if not from_position:
            return CDCBatchFetch(events=[], start_position=cur_ver, end_position=cur_ver)
        from_ver, from_pk = _parse_ct_cursor(from_position)
        if from_pk is None and int(cur_ver) <= from_ver:
            return CDCBatchFetch(events=[], start_position=cur_ver, end_position=cur_ver)
        if from_pk is not None and int(cur_ver) < from_ver:
            return CDCBatchFetch(events=[], start_position=from_position, end_position=from_position)

        if not table.primary_keys:
            raise ValueError(
                f"SQL Server Change Tracking for '{table.table_name}' requires primary_keys."
            )
        if from_pk is not None and not all(k in from_pk for k in table.primary_keys):
            raise ValueError(
                f"SQL Server Change Tracking cursor missing primary key columns for '{table.table_name}': {from_position!r}"
            )

        table_id = f"{self.db.config.connection_id}::{table.table_id}"
        qschema = table.schema_name.replace("]", "]]")
        qtbl = table.table_name.replace("]", "]]")
        qtable = f"[{qschema}].[{qtbl}]"
        q_pks = [pk.replace("]", "]]") for pk in table.primary_keys]
        join_cond = " AND ".join(f"ct.[{qpk}] = t.[{qpk}]" for qpk in q_pks)
        pk_select = ", ".join(f"ct.[{qpk}] AS __pk_{qpk}" for qpk in q_pks)
        col_select = ", ".join(f"t.[{c.name.replace(']', ']]')}]" for c in table.columns)
        order_clause = ", ".join(["ct.SYS_CHANGE_VERSION ASC"] + [f"ct.[{qpk}] ASC" for qpk in q_pks])

        last_ver_param = (from_ver - 1) if (from_pk is not None and from_ver > 0) else from_ver
        params: dict[str, Any] = {"last_ver": last_ver_param}
        where_sql = ""
        if from_pk is not None:
            params["_ct_ver"] = from_ver
            or_clauses: list[str] = []
            for i in range(len(table.primary_keys)):
                eq_parts: list[str] = []
                for j in range(i):
                    p_eq = f"_ct_eq_{i}_{j}"
                    params[p_eq] = from_pk[table.primary_keys[j]]
                    eq_parts.append(f"ct.[{q_pks[j]}] = :{p_eq}")
                p_gt = f"_ct_gt_{i}"
                params[p_gt] = from_pk[table.primary_keys[i]]
                eq_parts.append(f"ct.[{q_pks[i]}] > :{p_gt}")
                or_clauses.append("(" + " AND ".join(eq_parts) + ")")
            keyset_sql = " OR ".join(or_clauses)
            where_sql = f"WHERE ct.SYS_CHANGE_VERSION > :_ct_ver OR (ct.SYS_CHANGE_VERSION = :_ct_ver AND ({keyset_sql}))"

        rows = self.db.execute_read_only(
            f"""
            SELECT TOP ({int(batch_size)}) ct.SYS_CHANGE_VERSION, ct.SYS_CHANGE_OPERATION,
                   {pk_select}, {col_select}
            FROM CHANGETABLE(CHANGES {qtable}, :last_ver) AS ct
            LEFT JOIN {qtable} AS t ON {join_cond}
            {where_sql}
            ORDER BY {order_clause}
            """,
            params,
        )
        events: list[CDCEvent] = []
        op_map: dict[str, CDCOperation] = {"I": "INSERT", "U": "UPDATE", "D": "DELETE"}
        for r in rows:
            op_code = str(r["SYS_CHANGE_OPERATION"]).upper()
            op = op_map.get(op_code)
            if op is None:
                raise ValueError(
                    f"Unsupported SQL Server SYS_CHANGE_OPERATION {r['SYS_CHANGE_OPERATION']!r} "
                    f"on '{table.table_name}'."
                )
            pos = str(r["SYS_CHANGE_VERSION"])
            pk = {k: r.get(f"__pk_{k}") for k in table.primary_keys}
            after = None if op == "DELETE" else {c.name: r.get(c.name) for c in table.columns}
            events.append(
                CDCEvent(
                    event_id=make_event_id(
                        tenant_id=self.db.config.tenant_id,
                        connection_id=self.db.config.connection_id,
                        table_id=table_id,
                        source_position=pos,
                        sequence_number=0,
                        operation=op,
                        primary_key=pk,
                    ),
                    tenant_id=self.db.config.tenant_id,
                    database_id=self.db.config.database_name,
                    connection_id=self.db.config.connection_id,
                    table_name=table.table_name,
                    table_id=table_id,
                    primary_key=pk,
                    operation=op,
                    before_image=pk if op == "DELETE" else None,
                    after_image=after,
                    source_position=pos,
                    event_timestamp=utc_now_iso(),
                    sequence_number=0,
                )
            )
        has_more = len(rows) >= batch_size
        if has_more and events:
            last_pk_json = json.dumps(events[-1].primary_key, sort_keys=True, separators=(",", ":"), default=str)
            end_pos = f"{events[-1].source_position}:{last_pk_json}"
        else:
            end_pos = cur_ver
        return CDCBatchFetch(events=events, start_position=from_position, end_position=end_pos, has_more=has_more)
