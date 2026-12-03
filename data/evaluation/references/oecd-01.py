df = sql("""SELECT observation FROM dataset_oecd_dsd_eo_df_eo
WHERE ref_area = 'Japan' AND measure = 'Gross domestic product, volume, growth' AND freq = 'Annual' AND time_period = '2026'""")
print(f"The OECD Economic Outlook projects real GDP growth in Japan of {float(df['observation'][0]):.2f}% in 2026.")
