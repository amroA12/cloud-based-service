import io
import json
from datetime import datetime, timezone

import pandas as pd
import streamlit as st
from streamlit.runtime.scriptrunner import get_script_run_ctx

import cloud
import config
import helpers

st.set_page_config(page_title="Spark Data Service", layout="wide")

TASK_ORDER = ["supervised", "kmeans", "correlation", "time_agg"]
TASK_TITLES = {
    "supervised": "Supervised learning",
    "kmeans": "K-Means clustering",
    "correlation": "Correlation",
    "time_agg": "Time aggregation",
}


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


# ---------------- Upload dataset ----------------

def page_upload():
    st.header("Upload dataset")
    st.caption("Upload a CSV, JSON or Parquet file. It is checked here first, then stored in the cloud.")

    f = st.file_uploader("Choose a file", type=["csv", "json", "parquet"], key="uploader")
    if f is not None:
        data = f.getvalue()
        info = helpers.inspect_upload(f.name, data)
        if not info["ok"]:
            st.error(info["error"])
        else:
            show_upload_info(f.name, data, info)

    st.subheader("Uploaded datasets")
    datasets = cloud.list_datasets()
    if not datasets:
        st.info("No datasets uploaded yet.")
        return
    rows = []
    for d in datasets:
        rows.append({
            "dataset id": d.get("dataset_id"),
            "name": d.get("name"),
            "format": d.get("format"),
            "size (MB)": round(d.get("size_bytes", 0) / (1024 * 1024), 2),
            "columns": len(d.get("columns", [])),
            "rows": d.get("num_rows"),
            "uploaded at": d.get("uploaded_at"),
        })
    st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)


def show_upload_info(name, data, info):
    size = len(data)
    st.subheader("File info")
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Name", name)
    c2.metric("Format", info["format"])
    c3.metric("Size (MB)", round(size / (1024 * 1024), 2))
    c4.metric("Columns", len(info["columns"]))
    if info["num_rows"] is not None:
        c5.metric("Rows", info["num_rows"])

    preview = info["preview"]
    left, right = st.columns([1, 2])
    with left:
        st.markdown("**Columns and types**")
        types = pd.DataFrame({
            "column": list(preview.columns),
            "type": [str(t) for t in preview.dtypes],
        })
        st.dataframe(types, use_container_width=True, hide_index=True)
    with right:
        st.markdown("**Preview (first 5 rows)**")
        st.dataframe(preview, use_container_width=True, hide_index=True)

    if st.button("Upload to cloud", type="primary", key="upload_btn"):
        dataset_id = helpers.new_id("ds")
        try:
            with st.spinner("Uploading..."):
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
            st.error(f"Upload failed: {e}")
            return
        st.success(f"Dataset uploaded: {s3_path}")


# ---------------- New job ----------------

def page_new_job():
    st.header("New job")
    st.caption("Choose a dataset, how to prepare it, and which analytics tasks to run on the Spark cluster.")

    datasets = cloud.list_datasets()
    if not datasets:
        st.info("No datasets yet. Upload one first on the 'Upload dataset' page.")
        return

    by_id = {d["dataset_id"]: d for d in datasets}
    ds_id = st.selectbox(
        "Dataset", list(by_id.keys()), key="job_dataset",
        format_func=lambda i: f"{by_id[i].get('name')} ({i})",
    )
    ds = by_id[ds_id]
    cols = ds.get("columns", [])
    nums = ds.get("numeric_columns", [])

    st.subheader("Data preparation")
    p1, p2 = st.columns(2)
    dups = p1.checkbox("Remove duplicates", key="prep_dups")
    missing = p2.radio(
        "Missing values", ["none", "drop", "fill"], horizontal=True, key="prep_missing",
        help="drop = remove rows with missing values, fill = mean for numbers and 'unknown' for text",
    )
    prep = {"drop_duplicates": dups, "missing": missing}

    st.subheader("Analytics tasks")
    tasks = {}

    if st.checkbox("Supervised learning", key="t_sup"):
        with st.container(border=True):
            target = st.selectbox("Target column", cols, key=f"sup_target_{ds_id}")
            opts = [c for c in nums if c != target]
            feats = st.multiselect("Feature columns (numeric)", opts, key=f"sup_feats_{ds_id}")
            tasks["supervised"] = {"target": target, "features": feats}

    if st.checkbox("K-Means clustering", key="t_km"):
        with st.container(border=True):
            feats = st.multiselect("Feature columns (numeric)", nums, key=f"km_feats_{ds_id}")
            k = st.slider("Number of clusters (k)", 2, 10, 4, key="km_k")
            tasks["kmeans"] = {"k": k, "features": feats}

    if st.checkbox("Correlation", key="t_cor"):
        with st.container(border=True):
            ccols = st.multiselect("Columns (numeric)", nums, key=f"cor_cols_{ds_id}")
            tasks["correlation"] = {"columns": ccols}

    if st.checkbox("Time aggregation", key="t_time"):
        with st.container(border=True):
            a, b = st.columns(2)
            time_col = a.selectbox("Time column", cols, key=f"ta_time_{ds_id}")
            value_col = b.selectbox("Value column (numeric)", nums, key=f"ta_value_{ds_id}")
            if value_col is None:
                st.warning("This dataset has no numeric column, so time aggregation cannot be used.")
            c, d = st.columns(2)
            gran = c.radio("Granularity", ["hour", "day", "month"], index=1, horizontal=True, key="ta_gran")
            group_col = d.selectbox(
                "Group column", cols, key=f"ta_group_{ds_id}",
                help="used instead if the time column cannot be read as a date",
            )
            if value_col is not None:
                tasks["time_agg"] = {
                    "time_col": time_col, "value_col": value_col,
                    "granularity": gran, "group_col": group_col,
                }

    if st.button("Submit job", type="primary", key="submit_job"):
        submit_job(ds, prep, tasks)


def submit_job(ds, prep, tasks):
    job_id = helpers.new_id("job")
    try:
        cfg = helpers.build_job_config(job_id, ds, config.BUCKET, prep, tasks)
    except ValueError as e:
        st.error(str(e))
        return

    # el tarteeb mohem: config -> submit -> save
    try:
        config_uri = cloud.write_text(f"jobs/{job_id}/config.json", json.dumps(cfg))
        cluster_id, step_id = cloud.submit_job(job_id, config_uri)
    except RuntimeError as e:
        st.error(str(e))
        return
    except Exception as e:
        st.error(f"Could not submit the job: {e}")
        return

    try:
        cloud.save_job({
            "job_id": job_id,
            "dataset_id": ds["dataset_id"],
            "dataset_name": ds.get("name", ""),
            "config": json.dumps(cfg),
            "cluster_id": cluster_id,
            "emr_step_id": step_id,
            "status": "queued",
            "created_at": now_iso(),
            "output_prefix": cfg["output_prefix"],
            "error": "",
        })
    except Exception as e:
        st.error(f"The job was submitted (step {step_id}) but could not be saved: {e}")
        return
    st.success(f"Job submitted: {job_id}. Follow it on the 'Jobs' page.")


# ---------------- Jobs ----------------

def page_jobs():
    st.header("Jobs")
    st.caption("Status is read from the cluster every time this page loads.")
    st.button("Refresh", key="refresh_jobs")

    jobs = cloud.list_jobs()
    if not jobs:
        st.info("No jobs yet. Create one on the 'New job' page.")
        return

    fresh = []
    for j in jobs:
        if j.get("status") not in ("completed", "failed"):
            try:
                j = cloud.refresh_job(j)
            except Exception as e:
                st.warning(f"Could not refresh {j.get('job_id')}: {e}")
        fresh.append(j)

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
            "job id": j.get("job_id"),
            "dataset": j.get("dataset_name"),
            "tasks": ", ".join(task_names(j.get("config", ""))),
            "status": j.get("status"),
            "created": j.get("created_at"),
            "started": j.get("started_at"),
            "ended": j.get("ended_at"),
            "duration": duration,
            "error": j.get("error", ""),
        })
    st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)

    failed = [j for j in fresh if j.get("status") == "failed"]
    if failed:
        st.subheader("Failed jobs")
        for j in failed:
            with st.expander(f"{j.get('job_id')} - error"):
                st.text(j.get("error") or "No error message.")


# ---------------- Results ----------------

def page_results():
    st.header("Results")
    st.caption("Results of completed jobs.")

    jobs = [j for j in cloud.list_jobs() if j.get("status") == "completed"]
    if not jobs:
        st.info("No completed jobs yet.")
        return

    by_id = {j["job_id"]: j for j in jobs}
    job_id = st.selectbox(
        "Job", list(by_id.keys()), key="res_job",
        format_func=lambda i: f"{i} ({by_id[i].get('dataset_name', '')})",
    )
    job = by_id[job_id]
    try:
        job_cfg = json.loads(job.get("config", "{}"))
    except Exception:
        job_cfg = {}

    summary = cloud.read_json(f"results/{job_id}/summary.json")
    if summary is None:
        st.warning("summary.json was not found for this job.")
        summary = {}

    show_prep(summary.get("prep"))
    show_profiles(job_id)

    names = [t for t in TASK_ORDER if t in job_cfg.get("tasks", {})]
    for e in summary.get("tasks", []):
        if e.get("task") in TASK_ORDER and e["task"] not in names:
            names.append(e["task"])
    names.sort(key=TASK_ORDER.index)

    if summary.get("tasks"):
        st.subheader("Tasks overview")
        st.dataframe(pd.DataFrame(summary["tasks"]), use_container_width=True, hide_index=True)

    for name in names:
        show_task(job_id, name, job_cfg.get("tasks", {}).get(name))

    show_downloads(job_id)


def show_prep(prep):
    st.subheader("Data preparation report")
    if not prep:
        st.warning("No preparation report found.")
        return
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Rows before", prep.get("rows_before"))
    c2.metric("Rows after", prep.get("rows_after"))
    c3.metric("Duplicates removed", prep.get("duplicates_removed"))
    c4.metric("Rows dropped (missing)", prep.get("rows_dropped_missing"))
    st.write(f"Missing values mode: **{prep.get('missing_mode')}**")
    if prep.get("rows_after") == 0:
        st.error("All rows were removed during data preparation, so no task could run. Try 'fill' or 'none' for missing values.")
    if prep.get("empty_columns"):
        st.info("These columns are entirely empty, so the preparation ignored them: " + ", ".join(prep["empty_columns"]))
    if prep.get("filled_columns"):
        st.write("Filled columns: " + ", ".join(prep["filled_columns"]))


def show_profiles(job_id):
    st.subheader("Data profile: before and after")
    before = cloud.read_json(f"results/{job_id}/profile_before.json")
    after = cloud.read_json(f"results/{job_id}/profile_after.json")
    left, right = st.columns(2)
    for col, title, prof in ((left, "Before preparation", before), (right, "After preparation", after)):
        with col:
            st.markdown(f"**{title}**")
            if prof is None:
                st.warning("Profile file not found.")
                continue
            m1, m2, m3 = st.columns(3)
            m1.metric("Rows", prof.get("rows"))
            m2.metric("Columns", prof.get("columns"))
            m3.metric("Size (bytes)", prof.get("size_bytes"))
            st.dataframe(pd.DataFrame(prof.get("column_info", [])), use_container_width=True, hide_index=True)


def show_task(job_id, name, task_cfg):
    st.divider()
    st.header(TASK_TITLES[name])
    if task_cfg:
        with st.expander("Selected configuration", expanded=True):
            st.json(task_cfg)

    res = cloud.read_json(f"results/{job_id}/{name}.json")
    if res is None:
        st.warning("Result file not found for this task.")
        return
    if res.get("status") != "ok":
        st.warning(res.get("reason") or f"Task finished with status {res.get('status')}.")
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
    st.write(f"Model: **{res.get('model')}** ({res.get('kind')}), target: **{res.get('target')}**")
    st.caption(f"Train rows: {res.get('train_rows')}, test rows: {res.get('test_rows')}")
    metrics = res.get("metrics", {})
    cols = st.columns(max(len(metrics), 1))
    for c, (k, v) in zip(cols, metrics.items()):
        c.metric(k, "n/a" if v is None else round(v, 4))
    if res.get("ignored_features"):
        st.caption("Ignored features: " + ", ".join(res["ignored_features"]))
    st.markdown("**Coefficients**")
    coefs = pd.DataFrame({
        "feature": list(res.get("coefficients", {}).keys()),
        "coefficient": list(res.get("coefficients", {}).values()),
    })
    st.dataframe(coefs, use_container_width=True, hide_index=True)
    sample = read_csv_from_s3(f"results/{job_id}/supervised_predictions.csv")
    if sample is not None:
        st.markdown("**Predictions sample**")
        st.dataframe(sample.head(50), use_container_width=True, hide_index=True)


def show_kmeans(job_id, res):
    sil = res.get("silhouette")
    st.metric("Silhouette", "n/a" if sil is None else round(sil, 4))
    sizes = res.get("cluster_sizes", {})
    if sizes:
        st.markdown("**Cluster sizes**")
        st.bar_chart(pd.Series(sizes, name="size").sort_index())
    st.markdown("**Cluster centers**")
    st.dataframe(pd.DataFrame(res.get("centers", [])), use_container_width=True, hide_index=True)
    sample = read_csv_from_s3(f"results/{job_id}/kmeans_sample.csv")
    if sample is not None:
        st.markdown("**Sample with cluster labels**")
        st.dataframe(sample.head(50), use_container_width=True, hide_index=True)


def show_correlation(res):
    cols = res.get("columns", [])
    # el matrix momken yb2a feha None
    matrix = pd.DataFrame(res.get("matrix", []), index=cols, columns=cols, dtype="float")
    st.markdown("**Pearson correlation matrix**")
    st.dataframe(matrix, use_container_width=True)
    pairs = res.get("top_pairs", [])
    if pairs:
        st.markdown("**Top pairs**")
        st.dataframe(pd.DataFrame(pairs), use_container_width=True, hide_index=True)


def show_time_agg(res):
    rows = pd.DataFrame(res.get("rows", []))
    if res.get("note"):
        st.info(res["note"])
    if rows.empty:
        st.warning("No rows in the result.")
        return
    st.dataframe(rows, use_container_width=True, hide_index=True)
    if res.get("mode") == "time":
        st.line_chart(rows.set_index("period")[["count"]])
    else:
        st.bar_chart(rows.set_index("group")[["count"]])


def show_downloads(job_id):
    st.divider()
    st.header("Downloads")
    try:
        files = cloud.list_outputs(job_id)
    except Exception as e:
        st.warning(f"Could not list output files: {e}")
        files = []
    if not files:
        st.info("No output files found.")
    for name, size in files:
        try:
            data = cloud.read_bytes(f"results/{job_id}/{name}")
        except Exception:
            st.warning(f"Could not read {name}.")
            continue
        st.download_button(
            f"{name} ({round(size / 1024, 1)} KB)", data=data, file_name=name,
            key=f"dl_{job_id}_{name}",
        )
    st.markdown("**Prepared dataset (Parquet)**")
    st.code(f"s3://{config.BUCKET}/results/{job_id}/prepared/")


# ---------------- main ----------------

PAGES = {
    "Upload dataset": page_upload,
    "New job": page_new_job,
    "Jobs": page_jobs,
    "Results": page_results,
}


def main():
    st.sidebar.title("Spark Data Service")
    page = st.sidebar.radio("Page", list(PAGES.keys()), key="page")
    PAGES[page]()


# lw et3amal import bara streamlit myshtghalsh 3shan ma yeklemsh AWS
if get_script_run_ctx() is not None:
    main()
