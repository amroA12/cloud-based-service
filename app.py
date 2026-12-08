import io
import json
import os
import subprocess
import sys
from datetime import datetime, timezone

import pandas as pd
import streamlit as st
from streamlit.runtime.scriptrunner import get_script_run_ctx

import cloud
import config
import helpers
import sparkrun
import ui
from i18n import LANGS, t

st.set_page_config(page_title="Spark Data Service", layout="wide")

TASK_ORDER = ["supervised", "kmeans", "correlation", "time_agg"]
STEPS = ["upload", "new_job", "jobs", "results", "performance"]


def task_title(name):
    return t(f"t_{name}") if name in TASK_ORDER else name


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def parse_time(s):
    try:
        return datetime.fromisoformat(s)
    except Exception:
        return None


def task_names(config_str):
    # lw el config bayza nrg3 fady
    try:
        return list(json.loads(config_str).get("tasks", {}).keys())
    except Exception:
        return []


def read_csv_from_s3(path):
    try:
        data = cloud.read_bytes(path)
        return pd.read_csv(io.BytesIO(data))
    except Exception:
        return None


def short_time(s):
    d = parse_time(s or "")
    return d.strftime("%Y-%m-%d %H:%M:%S") if d else (s or "")


def status_label(status):
    key = f"st_{status}"
    try:
        return t(key)
    except KeyError:
        return status


def table(rows_or_df, headers=None):
    df = rows_or_df if isinstance(rows_or_df, pd.DataFrame) else pd.DataFrame(rows_or_df)
    if headers:
        df = df.rename(columns={k: t(v) for k, v in headers.items()})
    st.dataframe(df, use_container_width=True, hide_index=True)


def nav_label(page):
    # "1\\." 3shan el markdown ma y3melhash list w y5abby el rakam
    if page == "home":
        return t("page_home")
    return f"{STEPS.index(page) + 1}\\. {t(f'page_{page}')}"


def go_to(page):
    st.session_state["page"] = page


# ---------------- Home ----------------

def page_home():
    ui.page_title(t("home_title"), t("home_sub"))

    st.subheader(t("how"))
    for i, key in enumerate(STEPS, start=1):
        st.markdown(f"{i}. **{t(f'page_{key}')}**: {t(f'step{i}_d')}")

    st.subheader(t("status_title"))
    try:
        datasets = cloud.list_datasets()
        jobs = cloud.list_jobs()
    except Exception:
        datasets, jobs = [], []
    alive = sparkrun.alive_workers()
    m1, m2, m3, m4 = st.columns(4)
    m1.metric(t("m_datasets"), len(datasets))
    m2.metric(t("m_jobs"), len(jobs))
    m3.metric(t("m_completed"), sum(1 for j in jobs if j.get("status") == "completed"))
    m4.metric(t("m_workers"), "—" if alive is None else alive)

    with st.expander(t("arch_title"), expanded=False):
        st.markdown(t("arch_text"))


# ---------------- Upload dataset ----------------

def page_upload():
    ui.page_title(t("up_title"), t("up_help"))

    f = st.file_uploader(t("choose_file"), type=["csv", "json", "parquet"], key="uploader")
    if f is not None:
        data = f.getvalue()
        info = helpers.inspect_upload(f.name, data)
        if not info["ok"]:
            st.error(info["error"])
        else:
            show_upload_info(f.name, data, info)

    st.subheader(t("uploaded_list"))
    datasets = cloud.list_datasets()
    if not datasets:
        st.info(t("no_datasets"))
        return
    rows = []
    for d in datasets:
        rows.append({
            "id": d.get("dataset_id"),
            "name": d.get("name"),
            "format": d.get("format"),
            "size": round(d.get("size_bytes", 0) / (1024 * 1024), 2),
            "columns": len(d.get("columns", [])),
            "rows": d.get("num_rows"),
            "uploaded": short_time(d.get("uploaded_at")),
        })
    table(rows, {"id": "h_dataset_id", "name": "name", "format": "format", "size": "size_mb",
                 "columns": "columns", "rows": "rows", "uploaded": "h_uploaded"})


def show_upload_info(name, data, info):
    size = len(data)
    with st.container(border=True):
        ui.section(t("file_info"))
        c1, c2, c3, c4, c5 = st.columns(5)
        c1.metric(t("name"), name)
        c2.metric(t("format"), info["format"])
        c3.metric(t("size_mb"), round(size / (1024 * 1024), 2))
        c4.metric(t("columns"), len(info["columns"]))
        if info["num_rows"] is not None:
            c5.metric(t("rows"), info["num_rows"])

        preview = info["preview"]
        left, right = st.columns([1, 2])
        with left:
            st.markdown(f"**{t('cols_types')}**")
            table({"column": list(preview.columns), "type": [str(x) for x in preview.dtypes]},
                  {"column": "h_column", "type": "h_type"})
        with right:
            st.markdown(f"**{t('preview')}**")
            st.dataframe(preview, use_container_width=True, hide_index=True)

        if st.button(t("upload_btn"), type="primary", key="upload_btn"):
            dataset_id = helpers.new_id("ds")
            try:
                with st.spinner(t("uploading")):
                    s3_path = cloud.upload_file(io.BytesIO(data), size, f"uploads/{dataset_id}/{name}")
                    doc = {
                        "dataset_id": dataset_id,
                        "name": name,
                        "format": info["format"],
                        "s3_path": s3_path,
                        "size_bytes": size,
                        "uploaded_at": now_iso(),
                        "columns": info["columns"],
                        "numeric_columns": info["numeric_columns"],
                        "json_multiline": info["json_multiline"],
                    }
                    # DynamoDB mabyakhodsh float, fa el num_rows int aw mafeesh
                    if info["num_rows"] is not None:
                        doc["num_rows"] = int(info["num_rows"])
                    cloud.save_dataset(doc)
            except Exception as e:
                st.error(t("upload_failed", e=e))
                return
            st.success(t("uploaded", p=s3_path))
            st.button(t("next", s=t("page_new_job")), key="next_new_job", on_click=go_to, args=("new_job",))


# ---------------- New job ----------------

def page_new_job():
    ui.page_title(t("nj_title"), t("nj_help"))

    datasets = cloud.list_datasets()
    if not datasets:
        st.info(t("nj_no_ds"))
        return

    # 1) dataset
    with st.container(border=True):
        ui.section(t("s1"))
        by_id = {d["dataset_id"]: d for d in datasets}
        ds_id = st.selectbox(
            t("dataset"), list(by_id.keys()), key="job_dataset",
            format_func=lambda i: f"{by_id[i].get('name')} ({i})",
        )
        ds = by_id[ds_id]
        cols = ds.get("columns", [])
        nums = ds.get("numeric_columns", [])
        st.caption(t("ds_cols", n=len(cols), m=len(nums)))

    # 2) preparation
    with st.container(border=True):
        ui.section(t("s2"))
        p1, p2 = st.columns(2)
        dups = p1.checkbox(t("dups"), key="prep_dups")
        missing = p2.radio(
            t("missing"), ["none", "drop", "fill"], horizontal=True, key="prep_missing",
            format_func=lambda m: t(f"miss_{m}"), help=t("missing_help"),
        )
        prep = {"drop_duplicates": dups, "missing": missing}

    # 3) analytics
    tasks = {}
    with st.container(border=True):
        ui.section(t("s3"))
        st.caption(t("s3_help"))

        if st.checkbox(t("t_supervised"), key="t_sup"):
            ui.task_desc(t("d_supervised"))
            with st.container(border=True):
                target = st.selectbox(t("target"), cols, key=f"sup_target_{ds_id}")
                opts = [c for c in nums if c != target]
                feats = st.multiselect(t("features"), opts, key=f"sup_feats_{ds_id}")
                tasks["supervised"] = {"target": target, "features": feats}

        if st.checkbox(t("t_kmeans"), key="t_km"):
            ui.task_desc(t("d_kmeans"))
            with st.container(border=True):
                feats = st.multiselect(t("features"), nums, key=f"km_feats_{ds_id}")
                k = st.slider(t("k"), 2, 10, 4, key="km_k")
                tasks["kmeans"] = {"k": k, "features": feats}

        if st.checkbox(t("t_correlation"), key="t_cor"):
            ui.task_desc(t("d_correlation"))
            with st.container(border=True):
                ccols = st.multiselect(t("corr_cols"), nums, key=f"cor_cols_{ds_id}")
                tasks["correlation"] = {"columns": ccols}

        if st.checkbox(t("t_time_agg"), key="t_time"):
            ui.task_desc(t("d_time_agg"))
            with st.container(border=True):
                a, b = st.columns(2)
                time_col = a.selectbox(t("time_col"), cols, key=f"ta_time_{ds_id}")
                value_col = b.selectbox(t("value_col"), nums, key=f"ta_value_{ds_id}")
                if value_col is None:
                    st.warning(t("no_numeric"))
                c, d = st.columns(2)
                gran = c.radio(t("gran"), ["hour", "day", "month"], index=1, horizontal=True, key="ta_gran",
                               format_func=lambda g: t(f"g_{g}"))
                others = [x for x in cols if x != time_col] or cols
                group_col = d.selectbox(t("group_col"), others, key=f"ta_group_{ds_id}", help=t("group_help"))
                if value_col is not None:
                    tasks["time_agg"] = {
                        "time_col": time_col, "value_col": value_col,
                        "granularity": gran, "group_col": group_col,
                    }

    # 4) cluster size
    with st.container(border=True):
        ui.section(t("s4"))
        st.caption(t("s4_help", c=config.CORES_PER_WORKER))
        alive = sparkrun.alive_workers()
        if alive is None:
            st.warning(t("master_down"))
        else:
            st.caption(t("workers_now", n=alive))
        workers = st.select_slider(t("workers"), options=config.WORKER_CHOICES, value=1, key="job_workers")

    # 5) run
    with st.container(border=True):
        ui.section(t("s5"))
        st.markdown(t("run_summary", ds=ds.get("name", ""), n=len(tasks), w=workers))
        if st.button(t("submit"), type="primary", key="submit_job"):
            submit_job(ds, prep, tasks, workers)


def check_workers(workers):
    alive = sparkrun.alive_workers()
    if alive is None:
        raise RuntimeError(t("master_down"))
    if alive < int(workers):
        raise RuntimeError(t("not_enough", w=workers, n=alive))


def submit_job(ds, prep, tasks, workers=1):
    job_id = helpers.new_id("job")
    try:
        cfg = helpers.build_job_config(job_id, ds, config.BUCKET, prep, tasks, workers, config.PARTITIONS)
        check_workers(workers)
    except (ValueError, RuntimeError) as e:
        st.error(str(e))
        return

    # el tarteeb mohem: config -> save (queued) -> start runner
    try:
        config_uri = cloud.write_text(f"jobs/{job_id}/config.json", json.dumps(cfg))
        job = {
            "job_id": job_id,
            "dataset_id": ds["dataset_id"],
            "dataset_name": ds.get("name", ""),
            "config": json.dumps(cfg),
            "config_uri": config_uri,
            "workers": int(workers),
            "status": "queued",
            "created_at": now_iso(),
            "output_prefix": cfg["output_prefix"],
            "error": "",
        }
        cloud.save_job(job)
    except Exception as e:
        st.error(t("save_failed", e=e))
        return

    try:
        cloud.submit_job(job_id)
    except Exception as e:
        job["status"] = "failed"
        job["error"] = f"Could not start the job: {e}"
        job["ended_at"] = now_iso()
        cloud.save_job(job)
        st.error(t("start_failed", e=e))
        return
    st.success(t("submitted", id=job_id, w=workers))
    st.button(t("next", s=t("page_jobs")), key="next_jobs", on_click=go_to, args=("jobs",))


# ---------------- Jobs ----------------

def page_jobs():
    ui.page_title(t("jobs_title"), t("jobs_help"))
    st.button(t("refresh"), key="refresh_jobs")

    jobs = cloud.list_jobs()
    if not jobs:
        st.info(t("no_jobs"))
        return

    fresh = []
    for j in jobs:
        if j.get("status") not in ("completed", "failed"):
            try:
                j = cloud.refresh_job(j)
            except Exception as e:
                st.warning(t("refresh_fail", id=j.get("job_id"), e=e))
        fresh.append(j)

    counts = {s: sum(1 for j in fresh if j.get("status") == s) for s in ("queued", "running", "completed", "failed")}
    cols = st.columns(4)
    for c, (s, n) in zip(cols, counts.items()):
        c.metric(status_label(s), n)

    rows = []
    for j in fresh:
        duration = ""
        s = parse_time(j.get("started_at") or "")
        e = parse_time(j.get("ended_at") or "")
        if s and e:
            try:
                duration = f"{int((e - s).total_seconds())} s"
            except Exception:
                duration = ""
        rows.append({
            "job_id": j.get("job_id"),
            "status": status_label(j.get("status")),
            "dataset": j.get("dataset_name"),
            "tasks": ", ".join(task_names(j.get("config", ""))),
            "workers": j.get("workers"),
            "duration": duration,
            "spark": j.get("total_seconds"),
            "created": short_time(j.get("created_at")),
            "started": short_time(j.get("started_at")),
            "ended": short_time(j.get("ended_at")),
            "error": j.get("error", ""),
        })
    table(rows, {"job_id": "h_job_id", "status": "h_status", "dataset": "h_dataset", "tasks": "h_tasks",
                 "workers": "h_workers", "duration": "h_duration", "spark": "h_spark", "created": "h_created",
                 "started": "h_started", "ended": "h_ended", "error": "h_error"})

    failed = [j for j in fresh if j.get("status") == "failed"]
    if failed:
        st.subheader(t("failed_jobs"))
        for j in failed:
            with st.expander(t("error_of", id=j.get("job_id"))):
                st.text(j.get("error") or t("no_error_msg"))


# ---------------- Results ----------------

def page_results():
    ui.page_title(t("res_title"), t("res_help"))

    jobs = [j for j in cloud.list_jobs() if j.get("status") == "completed"]
    if not jobs:
        st.info(t("no_completed"))
        return

    by_id = {j["job_id"]: j for j in jobs}
    job_id = st.selectbox(
        t("job"), list(by_id.keys()), key="res_job",
        format_func=lambda i: f"{i} ({by_id[i].get('dataset_name', '')})",
    )
    job = by_id[job_id]
    try:
        job_cfg = json.loads(job.get("config", "{}"))
    except Exception:
        job_cfg = {}

    summary = cloud.read_json(f"results/{job_id}/summary.json")
    if summary is None:
        st.warning(t("no_summary"))
        summary = {}

    names = [x for x in TASK_ORDER if x in job_cfg.get("tasks", {})]
    for e in summary.get("tasks", []):
        if e.get("task") in TASK_ORDER and e["task"] not in names:
            names.append(e["task"])
    names.sort(key=TASK_ORDER.index)

    tabs = st.tabs([t("tab_prep")] + [task_title(n) for n in names] + [t("tab_downloads")])
    with tabs[0]:
        show_prep(summary.get("prep"))
        show_profiles(job_id)
        if summary.get("tasks"):
            st.subheader(t("tasks_overview"))
            table(summary["tasks"])
    for tab, name in zip(tabs[1:-1], names):
        with tab:
            show_task(job_id, name, job_cfg.get("tasks", {}).get(name))
    with tabs[-1]:
        show_downloads(job_id)


def show_prep(prep):
    st.subheader(t("prep_report"))
    if not prep:
        st.warning(t("no_prep"))
        return
    c1, c2, c3, c4 = st.columns(4)
    c1.metric(t("rows_before"), prep.get("rows_before"))
    c2.metric(t("rows_after"), prep.get("rows_after"))
    c3.metric(t("dups_removed"), prep.get("duplicates_removed"))
    c4.metric(t("rows_dropped"), prep.get("rows_dropped_missing"))
    st.write(t("missing_mode", m=prep.get("missing_mode")))
    if prep.get("rows_after") == 0:
        st.error(t("all_removed"))
    if prep.get("empty_columns"):
        st.info(t("empty_cols") + ", ".join(prep["empty_columns"]))
    if prep.get("filled_columns"):
        st.write(t("filled_cols") + ", ".join(prep["filled_columns"]))


def show_profiles(job_id):
    st.subheader(t("profile"))
    before = cloud.read_json(f"results/{job_id}/profile_before.json")
    after = cloud.read_json(f"results/{job_id}/profile_after.json")
    left, right = st.columns(2)
    for col, title, prof in ((left, t("before"), before), (right, t("after"), after)):
        with col:
            st.markdown(f"**{title}**")
            if prof is None:
                st.warning(t("no_profile"))
                continue
            m1, m2, m3 = st.columns(3)
            m1.metric(t("rows"), prof.get("rows"))
            m2.metric(t("columns"), prof.get("columns"))
            m3.metric(t("size_bytes"), prof.get("size_bytes"))
            table(prof.get("column_info", []))


def show_task(job_id, name, task_cfg):
    st.subheader(task_title(name))
    ui.task_desc(t(f"d_{name}"))
    if task_cfg:
        with st.expander(t("selected_cfg"), expanded=False):
            st.json(task_cfg)

    res = cloud.read_json(f"results/{job_id}/{name}.json")
    if res is None:
        st.warning(t("no_result"))
        return
    if res.get("status") != "ok":
        st.warning(res.get("reason") or t("task_status", s=res.get("status")))
        return

    if name == "supervised":
        show_supervised(job_id, res)
    elif name == "kmeans":
        show_kmeans(job_id, res)
    elif name == "correlation":
        show_correlation(res)
    else:
        show_time_agg(res)


def show_supervised(job_id, res):
    st.write(t("model_line", m=res.get("model"), k=res.get("kind"), t=res.get("target")))
    st.caption(t("train_test", a=res.get("train_rows"), b=res.get("test_rows")))
    metrics = res.get("metrics", {})
    cols = st.columns(max(len(metrics), 1))
    for c, (k, v) in zip(cols, metrics.items()):
        c.metric(k, "n/a" if v is None else round(v, 4))
    st.caption(t("sup_explain"))
    if res.get("ignored_features"):
        st.caption(t("ignored") + ", ".join(res["ignored_features"]))
    st.markdown(f"**{t('coefs')}**")
    table({"feature": list(res.get("coefficients", {}).keys()),
           "coefficient": list(res.get("coefficients", {}).values())},
          {"feature": "h_feature", "coefficient": "h_coef"})
    sample = read_csv_from_s3(f"results/{job_id}/supervised_predictions.csv")
    if sample is not None:
        st.markdown(f"**{t('preds')}**")
        st.dataframe(sample.head(50), use_container_width=True, hide_index=True)


def show_kmeans(job_id, res):
    sil = res.get("silhouette")
    st.metric(t("silhouette"), "n/a" if sil is None else round(sil, 4))
    st.caption(t("sil_explain"))
    sizes = res.get("cluster_sizes", {})
    left, right = st.columns(2)
    with left:
        if sizes:
            st.markdown(f"**{t('cluster_sizes')}**")
            st.bar_chart(pd.Series(sizes, name="size").sort_index())
    with right:
        st.markdown(f"**{t('cluster_centers')}**")
        table(res.get("centers", []))
    sample = read_csv_from_s3(f"results/{job_id}/kmeans_sample.csv")
    if sample is not None:
        st.markdown(f"**{t('sample_clusters')}**")
        st.dataframe(sample.head(50), use_container_width=True, hide_index=True)


def show_correlation(res):
    cols = res.get("columns", [])
    # el matrix momken yb2a feha None
    matrix = pd.DataFrame(res.get("matrix", []), index=cols, columns=cols, dtype="float")
    st.markdown(f"**{t('corr_matrix')}**")
    st.caption(t("corr_explain"))
    st.dataframe(matrix, use_container_width=True)
    pairs = res.get("top_pairs", [])
    if pairs:
        st.markdown(f"**{t('top_pairs')}**")
        table(pairs)


def show_time_agg(res):
    rows = pd.DataFrame(res.get("rows", []))
    if res.get("note"):
        st.info(res["note"])
    if rows.empty:
        st.warning(t("no_rows"))
        return
    if res.get("mode") == "time":
        st.line_chart(rows.set_index("period")[["count"]])
    else:
        st.bar_chart(rows.set_index("group")[["count"]])
    st.dataframe(rows, use_container_width=True, hide_index=True)


def show_downloads(job_id):
    st.subheader(t("downloads"))
    try:
        files = cloud.list_outputs(job_id)
    except Exception as e:
        st.warning(t("list_fail", e=e))
        files = []
    if not files:
        st.info(t("no_files"))
    cols = st.columns(3)
    for i, (name, size) in enumerate(files):
        try:
            data = cloud.read_bytes(f"results/{job_id}/{name}")
        except Exception:
            st.warning(t("read_fail", n=name))
            continue
        cols[i % 3].download_button(
            f"{name} ({round(size / 1024, 1)} KB)", data=data, file_name=name,
            key=f"dl_{job_id}_{name}", use_container_width=True,
        )
    st.markdown(f"**{t('prepared')}**")
    st.code(f"s3://{config.BUCKET}/results/{job_id}/prepared/")


# ---------------- Performance ----------------

def start_benchmark(job_id, workers, repeats):
    bid = helpers.new_id("bench")
    os.makedirs(config.LOG_DIR, exist_ok=True)
    here = os.path.dirname(os.path.abspath(__file__))
    cmd = [sys.executable, os.path.join(here, "bench.py"), "--job", job_id, "--id", bid,
           "--repeats", str(repeats), "--workers", *[str(w) for w in workers]]
    out = open(os.path.join(config.LOG_DIR, f"{bid}.log"), "w")
    subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT, start_new_session=True, cwd=here)
    return bid


def page_performance():
    ui.page_title(t("perf_title"))
    st.markdown(t("perf_help"))

    with st.expander(t("new_bench"), expanded=False):
        done = [j for j in cloud.list_jobs() if j.get("status") == "completed"]
        if not done:
            st.info(t("bench_need_job"))
        else:
            by_id = {j["job_id"]: j for j in done}
            job_id = st.selectbox(
                t("job_to_repeat"), list(by_id.keys()), key="bench_job",
                format_func=lambda i: f"{i} - {by_id[i].get('dataset_name')} - "
                                      f"{', '.join(task_names(by_id[i].get('config', '')))}",
            )
            workers = st.multiselect(t("sizes"), config.WORKER_CHOICES,
                                     default=config.WORKER_CHOICES, key="bench_workers")
            repeats = st.number_input(t("repeats"), 1, 5, 3, key="bench_repeats")
            st.caption(t("bench_fair"))
            if st.button(t("start_bench"), type="primary", key="bench_start"):
                if 1 not in workers:
                    st.error(t("need_1"))
                else:
                    try:
                        check_workers(max(workers))
                        bid = start_benchmark(job_id, sorted(workers), int(repeats))
                        st.success(t("bench_started", id=bid))
                    except RuntimeError as e:
                        st.error(str(e))

    st.button(t("refresh"), key="refresh_bench")
    benches = cloud.list_benchmarks()
    if not benches:
        st.info(t("no_bench"))
        return
    by_id = {b["benchmark_id"]: b for b in benches}
    bid = st.selectbox(
        t("benchmark"), list(by_id.keys()), key="bench_pick",
        format_func=lambda i: f"{i} - {by_id[i].get('dataset_name')} - {status_label(by_id[i].get('status'))}",
    )
    b = by_id[bid]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric(t("b_status"), status_label(b.get("status")))
    c2.metric(t("b_runs"), f"{b.get('done', 0)} / {b.get('total', 0)}")
    c3.metric(t("b_parts"), b.get("partitions"))
    c4.metric(t("b_vcpu"), b.get("cores_per_worker"))
    st.caption(t("base_info", j=b.get("base_job"), t=", ".join(b.get("tasks", [])), s=b.get("started_at")))
    if b.get("status") == "running":
        st.progress(min(1.0, b.get("done", 0) / max(1, b.get("total", 1))))
    if b.get("error"):
        st.error(b["error"])

    tables = cloud.read_json(f"benchmarks/{bid}/results.json")
    if not tables:
        runs = read_csv_from_s3(f"benchmarks/{bid}/runs.csv")
        if runs is not None:
            st.subheader(t("runs_so_far"))
            st.dataframe(runs, use_container_width=True, hide_index=True)
        return

    headers = {"workers": "col_workers", "seconds": "col_time", "speedup": "col_speedup", "efficiency": "col_eff"}
    for task, rows in tables.items():
        with st.container(border=True):
            st.subheader(t("whole_job") if task == "total" else task_title(task))
            best = max(rows, key=lambda r: r.get("speedup") or 0)
            st.markdown(t("best", w=best["workers"], s=best["speedup"]))
            table(rows, headers)
            chart = pd.DataFrame(rows).set_index("workers")
            a, b2 = st.columns(2)
            a.caption(t("col_time"))
            a.line_chart(chart[["seconds"]])
            b2.caption(t("col_speedup"))
            b2.line_chart(chart[["speedup"]])

    st.subheader(t("downloads"))
    cols = st.columns(3)
    for i, name in enumerate(("results.csv", "runs.csv", "charts.png")):
        try:
            data = cloud.read_bytes(f"benchmarks/{bid}/{name}")
            cols[i].download_button(name, data=data, file_name=f"{bid}-{name}",
                                    key=f"dl_{bid}_{name}", use_container_width=True)
        except Exception:
            pass


# ---------------- main ----------------

PAGES = {
    "home": page_home,
    "upload": page_upload,
    "new_job": page_new_job,
    "jobs": page_jobs,
    "results": page_results,
    "performance": page_performance,
}


def main():
    with st.sidebar:
        st.radio("Language / اللغة", list(LANGS.keys()), format_func=LANGS.get, horizontal=True, key="lang")
    ui.apply_style()
    with st.sidebar:
        st.title(t("app_title"))
        st.caption(t("app_sub"))
        page = st.radio(t("nav"), list(PAGES.keys()), key="page", format_func=nav_label)
        st.divider()
        alive = sparkrun.alive_workers()
        st.caption(t("cluster_down") if alive is None else t("cluster_ok", n=alive))
        st.caption(t("course"))
    PAGES[page]()


# lw et3amal import bara streamlit myshtghalsh 3shan ma yeklemsh AWS
if get_script_run_ctx() is not None:
    main()
