"""Single-writer SQLite ledger. Network I/O never spans a ledger transaction."""

import hashlib
import json
import math
import sqlite3
import uuid
from dataclasses import asdict

from .clock import LedgerClock
from .types import Budget, Job, RequestResult


class Ledger:
    def __init__(self, path: str, budget: Budget):
        self.owner = uuid.uuid4().hex
        self.lock = sqlite3.connect(
            ":memory:" if path == ":memory:" else path + ".owner", timeout=0
        )
        try:
            self.lock.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as exc:
            self.lock.close()
            raise RuntimeError("ledger already owned; use its broker") from exc
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.execute("pragma journal_mode=WAL")
        self.db.executescript(
            """
        create table if not exists meta(k text primary key,v text);
        create table if not exists jobs(id text primary key, digest text, state text, result text, deadline real, account text, eligible real default 0);
        create table if not exists attempts(token text primary key,id text, n integer,owner text,
          phase text,started real,headers real,first real,ended real,http integer,request_id text,
          reason text,basis text,estimate integer,usage integer,model text,scope text,delivered integer default 0,
          remote text default 'unconfirmed',local_closed integer default 0,receipt text, eligible real default 0, retry integer default 0, unique(id,n));
        create index if not exists by_time on attempts(ended);
        create table if not exists windows(scope text primary key, snapshot text);
        create table if not exists changes(t real,scope text,w integer,reason text,samples integer);
        """
        )
        if "lease_expires" not in {
            row[1] for row in self.db.execute("pragma table_info(attempts)")
        }:
            with self.db:
                self.db.execute("alter table attempts add column lease_expires real")
        raw = json.dumps(asdict(budget), sort_keys=True)
        old = self.db.execute("select v from meta where k='budget'").fetchone()
        if old and old[0] != raw:
            self.close()
            raise ValueError("ledger budget differs from configuration")
        self.clock = LedgerClock(self.db, writer=True)
        self.budget = budget
        with self.db:
            self.db.execute("insert or ignore into meta values('budget',?)", (raw,))
            self.beat()
        self.recover()
        self.live(0, 0)
        with self.db:
            for key, raw in self.db.execute(
                "select scope,snapshot from windows"
            ).fetchall():
                snapshot = dict(json.loads(raw), in_flight=0, waiting=0)
                self.db.execute(
                    "update windows set snapshot=? where scope=?",
                    (json.dumps(snapshot), key),
                )

    def live(self, active, waiting):
        with self.db:
            self.db.execute(
                "insert or replace into meta values('live',?)",
                (json.dumps([active, waiting]),),
            )

    def beat(self):
        with self.db:
            self.db.execute(
                "insert or replace into meta values('heartbeat',?)",
                (str(self.clock.now()),),
            )

    def recover(self):
        with self.db:
            for row in self.db.execute(
                "select * from attempts where phase in ('reserved','sent','received','unresolved')"
            ).fetchall():
                if row["phase"] == "received":
                    self.commit(row["token"])
                elif row["phase"] == "reserved":
                    self.db.execute(
                        "update attempts set phase='unused',ended=?,local_closed=1 where token=?",
                        (self.clock.now(), row["token"]),
                    )
                    self.db.execute(
                        "update jobs set state='queued' where id=?", (row["id"],)
                    )
                else:
                    result = RequestResult(
                        row["id"],
                        "unknown",
                        "owner_exit",
                        row["n"],
                        partial=bool(row["delivered"]),
                    )
                    self.finish(
                        row["token"], result, "process exited after dispatch", None
                    )

    def close(self):
        self.db.close()
        self.lock.close()

    def register(self, job: Job):
        digest = hashlib.sha256(
            json.dumps(asdict(job), sort_keys=True).encode()
        ).hexdigest()
        with self.db:
            self.db.execute(
                "insert or ignore into jobs(id,digest,state,account) values(?,?,'queued',?)",
                (job.id, digest, job.resource.scopes()[0]),
            )
        row = self.db.execute("select * from jobs where id=?", (job.id,)).fetchone()
        if row["digest"] != digest:
            raise ValueError("logical ID reused for a different job")
        if row["result"] and row["state"] != "queued":
            return RequestResult(**json.loads(row["result"]))

    def deadline(self, job_id, duration):
        with self.db:
            self.db.execute(
                "update jobs set deadline=coalesce(deadline,?) where id=?",
                (self.clock.now() + duration, job_id),
            )
            return self.db.execute(
                "select deadline from jobs where id=?", (job_id,)
            ).fetchone()[0]

    def spend(self):
        row = self.db.execute(
            """select count(*),coalesce(sum(is_retry),0),coalesce(sum(usage),0),
          coalesce(sum(case when usage is null then estimate else 0 end),0),
          count(case when usage is null and phase='closed' then 1 end) from
          (select *,row_number() over(partition by id order by n)>1 as is_retry from attempts where phase!='unused')"""
        ).fetchone()
        return dict(
            zip(
                (
                    "attempts",
                    "retries",
                    "tokens",
                    "unsettled_estimate",
                    "unknown_usage",
                ),
                row,
            )
        )

    def reserve(self, job: Job, max_attempts: int):
        with self.db:
            used = self.spend()
            n, charged = self.db.execute(
                "select coalesce(max(n),0)+1,count(case when phase!='unused' then 1 end) from attempts where id=?",
                (job.id,),
            ).fetchone()
            if (
                charged >= max_attempts
                or used["attempts"] >= self.budget.attempts
                or (charged and used["retries"] >= self.budget.retries)
                or (
                    self.budget.tokens is not None
                    and (
                        job.token_estimate <= 0
                        or used["tokens"]
                        + used["unsettled_estimate"]
                        + job.token_estimate
                        > self.budget.tokens
                    )
                )
            ):
                return None, charged
            token = uuid.uuid4().hex
            self.db.execute(
                """insert into attempts(token,id,n,owner,phase,started,estimate,model,scope)
              values(?,?,?,?,'reserved',?,?,?,?)""",
                (
                    token,
                    job.id,
                    n,
                    self.owner,
                    self.clock.now(),
                    job.token_estimate,
                    job.resource.model,
                    job.resource.scopes()[0],
                ),
            )
            self.db.execute("update jobs set state='running' where id=?", (job.id,))
        return token, charged + 1

    def mark(self, token, **fields):
        with self.db:
            return self.db.execute(
                "update attempts set "
                + ",".join(k + "=?" for k in fields)
                + " where token=? and owner=? and phase in ('reserved','sent','unresolved')",
                (*fields.values(), token, self.owner),
            ).rowcount

    def receipt(self, token, result, basis, usage, retry=False, eligible=0):
        return self.mark(
            token,
            phase="received",
            ended=self.clock.now(),
            reason=result.reason,
            basis=basis,
            local_closed=1,
            remote=(
                "completed"
                if result.state == "success" or result.reason == "business"
                else "unconfirmed"
            ),
            usage=usage,
            eligible=eligible,
            retry=int(bool(retry)),
            receipt=json.dumps(asdict(result)),
        )

    def commit(self, token):
        with self.db:
            row = self.db.execute(
                "select id,receipt,retry,eligible from attempts where token=? and phase='received'",
                (token,),
            ).fetchone()
            if not row:
                return False
            self.db.execute(
                "update attempts set phase='closed' where token=?", (token,)
            )
            self.db.execute(
                "update jobs set state=?,result=?,eligible=? where id=?",
                (
                    "queued" if row[2] else json.loads(row[1])["state"],
                    row[1],
                    row[3],
                    row[0],
                ),
            )
            return True

    def finish(self, token, result, basis, usage, retry=False, eligible=0):
        # Recovery takes ownership only after acquiring the exclusive process lock.
        if result.reason == "owner_exit":
            with self.db:
                self.db.execute(
                    "update attempts set owner=? where token=?", (self.owner, token)
                )
        if self.receipt(token, result, basis, usage, retry, eligible):
            self.commit(token)

    def previous(self, job_id):
        row = self.db.execute(
            "select result from jobs where id=?", (job_id,)
        ).fetchone()
        return RequestResult(**json.loads(row[0])) if row and row[0] else None

    def unblock(self, scope):
        with self.db:
            self.db.execute(
                """update jobs set state='queued',deadline=null where account=? and
                json_extract(result,'$.reason') in ('credential_blocked','quota_blocked')""",
                (scope,),
            )

    def terminal(self, result):
        with self.db:
            self.db.execute(
                "update jobs set state=?,result=? where id=?",
                (result.state, json.dumps(asdict(result)), result.id),
            )

    def status(self):
        now = self.clock.now()
        recent = self.db.execute(
            "select ended-started,reason from attempts where ended>=? and phase='closed'",
            (now - 60,),
        ).fetchall()
        times = sorted(r[0] for r in recent)
        spend = self.spend()
        costs = {
            m: n * self.budget.prices_per_million[m] / 1e6
            for m, n in self.db.execute(
                "select model,sum(usage) from attempts where usage is not null group by model"
            )
            if m in self.budget.prices_per_million
        }
        active, waiting = json.loads(
            self.db.execute("select v from meta where k='live'").fetchone()[0]
        )
        return dict(
            in_flight=active,
            waiting=waiting,
            jobs=dict(
                self.db.execute("select state,count(*) from jobs group by state")
            ),
            budget=spend,
            remaining_attempts=self.budget.attempts - spend["attempts"],
            estimated_cost=costs,
            remaining_retries=self.budget.retries - spend["retries"],
            remaining_tokens=(
                None
                if self.budget.tokens is None
                else self.budget.tokens - spend["tokens"] - spend["unsettled_estimate"]
            ),
            success_per_second=sum(r[1] == "ok" for r in recent) / 60,
            retry_rate=spend["retries"] / max(1, spend["attempts"]),
            p50=times[math.ceil(len(times) * 0.5) - 1] if times else None,
            p95=times[math.ceil(len(times) * 0.95) - 1] if times else None,
            unknown_outcomes=self.db.execute(
                "select count(*) from attempts where json_extract(receipt,'$.state')='unknown'"
            ).fetchone()[0],
            heartbeat=float(
                self.db.execute("select v from meta where k='heartbeat'").fetchone()[0]
            ),
            last_progress=self.db.execute("select max(ended) from attempts").fetchone()[
                0
            ],
            windows={
                r[0]: json.loads(r[1]) for r in self.db.execute("select * from windows")
            },
        )
