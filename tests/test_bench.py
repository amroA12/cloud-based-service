import bench

RUNS = [
    {"workers": 1, "repeat": 1, "tasks": {"kmeans": 10.0}, "total": 20.0},
    {"workers": 1, "repeat": 2, "tasks": {"kmeans": 12.0}, "total": 22.0},
    {"workers": 2, "repeat": 1, "tasks": {"kmeans": 6.0}, "total": 12.0},
    {"workers": 2, "repeat": 2, "tasks": {"kmeans": 5.0}, "total": 10.0},
]


def test_average_times():
    avg = bench.average_times(RUNS)
    assert avg["kmeans"] == {1: 11.0, 2: 5.5}
    assert avg["total"] == {1: 21.0, 2: 11.0}


def test_results_tables():
    t = bench.results_tables(RUNS)
    assert t["kmeans"][1] == {"workers": 2, "seconds": 5.5, "speedup": 2.0, "efficiency": 1.0}
    assert t["total"][1]["speedup"] == 1.91


def test_csv_outputs():
    assert bench.runs_csv(RUNS).splitlines()[1] == "1,1,kmeans,10.0"
    csv = bench.tables_csv(bench.results_tables(RUNS))
    assert csv.splitlines()[0] == "task,workers,avg_seconds,speedup,efficiency"
    assert "kmeans,2,5.5,2.0,1.0" in csv


def test_charts_png():
    png = bench.charts_png(bench.results_tables(RUNS))
    assert png[:4] == b"\x89PNG"
