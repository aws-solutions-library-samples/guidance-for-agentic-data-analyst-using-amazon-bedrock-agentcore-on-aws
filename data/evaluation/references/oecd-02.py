df = sql("""SELECT ref_area, time_period, observation FROM dataset_oecd_dsd_eo_df_eo
WHERE ref_area IN ('United States', 'Germany', 'Japan') AND measure = 'Gross domestic product, volume, growth'
AND freq = 'Annual' AND time_period IN ('2025', '2026') ORDER BY ref_area, time_period""")
print("Projected real GDP growth (%) in the latest OECD Economic Outlook:")
for _, r in df.iterrows():
    print(f"{r['ref_area']} {r['time_period']}: {float(r['observation']):.2f}")
