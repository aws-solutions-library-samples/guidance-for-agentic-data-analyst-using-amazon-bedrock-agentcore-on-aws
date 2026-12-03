df = sql("""SELECT observation FROM dataset_oecd_dsd_stri_df_stri_main
WHERE ref_area = 'Japan' AND activity LIKE 'Total services%' AND time_period = 2024""")
print(f"The overall (all services) Services Trade Restrictiveness Index of Japan in 2024 is {float(df['observation'][0]):.4f}.")
