"""Halaman Pelaporan (D4): jumlah kejadian dan jumlah sumber pelaporan berbeda per tahun (B2)."""
import pandas as pd
import streamlit as st

from dashboard import data


def format_bulat(nilai: int) -> str:
    return f"{int(nilai):,}".replace(",", ".")


def _validasi_versi(sumber_versi, versi_harapan: int, nama_sumber: str) -> None:
    if sumber_versi != versi_harapan:
        raise ValueError(
            f"Ketidakcocokan versi pada {nama_sumber}: label v{versi_harapan}, sumber v{sumber_versi}"
        )


def gabung_pelaporan(
    df_kubus: pd.DataFrame,
    df_sumber: pd.DataFrame,
    tahun_mulai: int,
    tahun_selesai: int,
) -> pd.DataFrame:
    """Gabungkan jumlah kejadian per tahun (kubus) dan jumlah sumber berbeda (B2) pada rentang terpilih."""
    kolom = ["tahun", "jumlah", "sumber", "kejadian_per_sumber"]
    if df_kubus.empty and df_sumber.empty:
        return pd.DataFrame([], columns=kolom)

    per_tahun = (
        df_kubus.groupby("tahun", as_index=False)[["jumlah"]].sum()
        if not df_kubus.empty
        else pd.DataFrame([], columns=["tahun", "jumlah"])
    )
    if not df_sumber.empty:
        gab = per_tahun.merge(df_sumber[["tahun", "sumber"]], on="tahun", how="outer")
    else:
        gab = per_tahun.copy()
        gab["sumber"] = pd.NA

    gab = gab[(gab["tahun"] >= int(tahun_mulai)) & (gab["tahun"] <= int(tahun_selesai))].sort_values(by="tahun").reset_index(drop=True)
    if gab.empty:
        return pd.DataFrame([], columns=kolom)

    rasio = []
    for _, row in gab.iterrows():
        j = row["jumlah"]
        s = row["sumber"]
        if pd.notna(j) and pd.notna(s) and float(s) > 0:
            rasio.append(float(j) / float(s))
        else:
            rasio.append(pd.NA)
    gab["kejadian_per_sumber"] = rasio
    return gab[kolom]


def render(versi: int, r) -> None:
    st.header("Pelaporan")
    st.caption(
        f"Versi data: v{versi}. Cakupan sumber pelaporan pada baris asli katalog S1 hasil pemrosesan batch "
        "(bukan pemantauan kejadian langsung). Kenaikan jumlah kejadian tercatat harus dibaca bersama "
        "jumlah sumber pelaporan tanpa klaim sebab-akibat. Data kosong dibedakan dari angka nol."
    )

    df_kubus = data.kubus(versi, r=r)
    _validasi_versi(df_kubus.attrs.get("versi"), versi, "kubus")

    df_sumber = data.sumber(versi, r=r)
    _validasi_versi(df_sumber.attrs.get("versi"), versi, "sumber:tahun")

    if df_kubus.empty and df_sumber.empty:
        st.warning(f"Kunci kubus dan sumber per tahun untuk v{versi} belum tersedia di Redis (hasil kosong).")
        return

    semua_tahun = sorted(
        set(int(x) for x in df_kubus["tahun"].unique()) | set(int(x) for x in df_sumber["tahun"].unique())
    )
    min_thn, max_thn = semua_tahun[0], semua_tahun[-1]
    bawaan_awal = 2007 if min_thn <= 2007 <= max_thn else min_thn
    bawaan_akhir = 2017 if min_thn <= 2017 <= max_thn else max_thn

    if min_thn < max_thn:
        rentang = st.slider(
            "Filter rentang tahun",
            min_value=min_thn,
            max_value=max_thn,
            value=(bawaan_awal, bawaan_akhir),
            key="d4_rentang_tahun",
        )
    else:
        rentang = (min_thn, max_thn)
        st.caption(f"Hanya tersedia satu tahun pada sumber: {min_thn}.")

    df_pel = gabung_pelaporan(df_kubus, df_sumber, rentang[0], rentang[1])
    if df_pel.empty:
        st.caption(f"Cakupan aktif: v{versi} | Rentang tahun: {rentang[0]} sampai {rentang[1]} | Observasi: hasil kosong.")
        st.warning("Tidak ada data pelaporan pada rentang tahun terpilih (hasil kosong, bukan nol).")
        return

    total_kejadian = int(df_pel["jumlah"].dropna().sum())
    tahun_sumber_terisi = int(df_pel["sumber"].notna().sum())
    st.caption(
        f"Cakupan aktif: v{versi} | Rentang tahun: {rentang[0]} sampai {rentang[1]} | "
        f"Observasi: {format_bulat(total_kejadian)} kejadian pada {len(df_pel)} tahun "
        f"({tahun_sumber_terisi} tahun memiliki catatan jumlah sumber B2, baris asli S1)."
    )

    peta_sumber = {int(row["tahun"]): int(row["sumber"]) for _, row in df_pel.dropna(subset=["sumber"]).iterrows()}
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Total kejadian rentang", format_bulat(total_kejadian))
    m2.metric("Sumber 2007", format_bulat(peta_sumber[2007]) if 2007 in peta_sumber else "Kosong")
    m3.metric("Sumber 2010", format_bulat(peta_sumber[2010]) if 2010 in peta_sumber else "Kosong")
    m4.metric("Sumber 2017", format_bulat(peta_sumber[2017]) if 2017 in peta_sumber else "Kosong")

    c_k, c_s = st.columns(2)
    with c_k:
        st.caption("Jumlah kejadian tercatat per tahun")
        st.line_chart(pd.DataFrame({"Kejadian": df_pel["jumlah"].values}, index=df_pel["tahun"].values))
    with c_s:
        st.caption("Jumlah sumber pelaporan berbeda per tahun (B2)")
        df_s_valid = df_pel.dropna(subset=["sumber"])
        if df_s_valid.empty:
            st.info("Tidak ada catatan jumlah sumber B2 pada rentang tahun terpilih (hasil kosong).")
        else:
            st.line_chart(pd.DataFrame({"Sumber berbeda": df_s_valid["sumber"].values}, index=df_s_valid["tahun"].values))

    st.dataframe(df_pel, width="stretch", hide_index=True)
