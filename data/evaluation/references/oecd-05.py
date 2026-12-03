df = sql("""SELECT observation FROM dataset_oecd_dsd_sha_df_sha
WHERE ref_area = 'France' AND time_period = 2022 AND measure = 'Expenditure' AND unit_measure = 'Percentage of GDP'
AND financing_scheme = 'Total' AND function = 'Total' AND provider = 'Total' AND mode_provision = 'Total'""")
print(f"France spent {float(df['observation'][0]):.2f}% of GDP on health in 2022 (total health expenditure).")
