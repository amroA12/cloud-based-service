def test_spark_works(trips_df):
    # lw el spark sha8al el count lazem yeb2a 30
    assert trips_df.count() == 30
