"""Halaman Pola dan keterkaitan (D3): musim per bulan (A2), korban per pemicu dan kategori (B1), dan akurasi lokasi (B4)."""
import pandas as pd
import streamlit as st

from dashboard import data

NAMA_BULAN = {
    1: "Januari",
    2: "Februari",
    3: "Maret",
    4: "April",
    5: "Mei",
    6: "Juni",
    7: "Juli",
    8: "Agustus",
    9: "September",
    10: "Oktober",
    11: "November",
    12: "Desember",
}
AKURASI_JAUH = frozenset({"25km", "50km", "100km", "250km"})


def format_bulat(nilai: int) -> str:
    return f"{int(nilai):,}".replace(",", ".")


def _validasi_versi(sumber_versi, versi_harapan: int, nama_sumber: str) -> None:
    if sumber_versi != versi_harapan:
        raise ValueError(
            f"Ketidakcocokan versi pada {nama_sumber}: label v{versi_harapan}, sumber v{sumber_versi}"
        )


def saring_kubus_d3(
    df: pd.DataFrame,
    negara_pilih: list[str] | None = None,
    kategori_pilih: list[str] | None = None,
) -> pd.DataFrame:
    hasil = df
    if negara_pilih:
        hasil = hasil[hasil["kode"].isin(negara_pilih)]
    if kategori_pilih:
        hasil = hasil[hasil["kategori"].isin(kategori_pilih)]
    salinan = hasil.copy()
    salinan.attrs["versi"] = df.attrs.get("versi")
    return salinan


def ringkas_bulanan(df: pd.DataFrame) -> pd.DataFrame:
    """Agregasi A2 per bulan (1 sampai 12) dari kubus tersaring."""
    kolom = ["bulan", "nama_bulan", "jumlah", "korban", "terisi"]
    if df.empty:
        return pd.DataFrame([], columns=kolom)
    per_bln = (
        df.groupby("bulan", as_index=False)[["jumlah", "korban", "terisi"]]
        .sum()
        .sort_values(by="bulan")
        .reset_index(drop=True)
    )
    per_bln["nama_bulan"] = [NAMA_BULAN.get(int(b), str(b)) for b in per_bln["bulan"]]
    return per_bln[kolom]


def ringkas_b1(df: pd.DataFrame) -> tuple[dict, pd.DataFrame]:
    """Hitung B1 dengan penyebut khusus baris berkorban terisi (memisahkan nilai kosong dari nol)."""
    kolom = [
        "pemicu",
        "kategori",
        "jumlah_kejadian",
        "terisi",
        "kosong_korban",
        "berkorban_lebih_0",
        "korban_nol",
        "total_korban",
        "rata_korban",
        "proporsi_berkorban",
    ]
    if df.empty:
        return {
            "kosong_hasil": True,
            "total_kejadian": None,
            "terisi": None,
            "berkorban": None,
            "korban_nol": None,
            "kosong_korban": None,
        }, pd.DataFrame([], columns=kolom)

    tot_j = int(df["jumlah"].sum())
    tot_t = int(df["terisi"].sum())
    tot_b = int(df["berkorban"].sum())
    ringkasan = {
        "kosong_hasil": False,
        "total_kejadian": tot_j,
        "terisi": tot_t,
        "berkorban": tot_b,
        "korban_nol": tot_t - tot_b,
        "kosong_korban": tot_j - tot_t,
    }

    grp = (
        df.groupby(["pemicu", "kategori"], as_index=False)[["jumlah", "terisi", "berkorban", "korban"]]
        .sum()
        .sort_values(by=["pemicu", "kategori"])
        .reset_index(drop=True)
    )
    baris = []
    for _, row in grp.iterrows():
        j = int(row["jumlah"])
        t = int(row["terisi"])
        b = int(row["berkorban"])
        k = int(row["korban"])
        baris.append({
            "pemicu": str(row["pemicu"]),
            "kategori": str(row["kategori"]),
            "jumlah_kejadian": j,
            "terisi": t,
            "kosong_korban": j - t,
            "berkorban_lebih_0": b,
            "korban_nol": t - b,
            "total_korban": k if t > 0 else pd.NA,
            "rata_korban": (k / t) if t > 0 else pd.NA,
            "proporsi_berkorban": (b / t) if t > 0 else pd.NA,
        })
    return ringkasan, pd.DataFrame(baris, columns=kolom)


def ringkas_b4(df_ak: pd.DataFrame, negara_pilih: list[str] | None = None) -> pd.DataFrame:
    """Hitung ringkasan ketelitian lokasi B4 per kode negara sesuai definisi results/analitik/b4.csv."""
    kolom = ["kode", "jumlah", "n_exact", "n_25km_lebih", "proporsi_exact", "proporsi_25km_lebih"]
    if df_ak.empty:
        return pd.DataFrame([], columns=kolom)
    sub = df_ak[df_ak["kode"].isin(negara_pilih)] if negara_pilih else df_ak
    if sub.empty:
        return pd.DataFrame([], columns=kolom)

    kerja = sub.copy()
    kerja["n_exact"] = [int(j) if a == "exact" else 0 for a, j in zip(kerja["akurasi"], kerja["jumlah"])]
    kerja["n_25km_lebih"] = [int(j) if a in AKURASI_JAUH else 0 for a, j in zip(kerja["akurasi"], kerja["jumlah"])]
    grp = (
        kerja.groupby("kode", as_index=False)[["jumlah", "n_exact", "n_25km_lebih"]]
        .sum()
        .sort_values(by="kode")
        .reset_index(drop=True)
    )
    grp["proporsi_exact"] = grp["n_exact"] / grp["jumlah"]
    grp["proporsi_25km_lebih"] = grp["n_25km_lebih"] / grp["jumlah"]
    return grp[kolom]


def render(versi: int, r) -> None:
    st.header("Pola dan keterkaitan")
    st.caption(
        f"Versi data: v{versi}. Analisis deskriptif pada baris asli katalog S1 hasil pemrosesan batch "
        "(bukan pemantauan kejadian langsung dan tidak mengklaim sebab-akibat). Data kosong dibedakan dari angka nol."
    )

    df_kubus = data.kubus(versi, r=r)
    _validasi_versi(df_kubus.attrs.get("versi"), versi, "kubus")

    df_ak = data.akurasi(versi, r=r)
    _validasi_versi(df_ak.attrs.get("versi"), versi, "akurasi")

    if df_kubus.empty and df_ak.empty:
        st.warning(f"Kunci kubus dan akurasi untuk v{versi} belum tersedia di Redis (hasil kosong).")
        return

    opsi_negara = sorted(str(x) for x in df_kubus["kode"].unique()) if not df_kubus.empty else []
    opsi_kategori = sorted(str(x) for x in df_kubus["kategori"].unique()) if not df_kubus.empty else []

    c1, c2 = st.columns(2)
    with c1:
        negara_pilih = st.multiselect(
            "Filter negara",
            opsi_negara,
            default=[],
            format_func=lambda k: "XX (Tanpa negara)" if k == "XX" else k,
            key="d3_negara",
        )
    with c2:
        kategori_pilih = st.multiselect("Filter kategori", opsi_kategori, default=[], key="d3_kategori")

    t_neg = ", ".join(negara_pilih) if negara_pilih else "semua"
    t_kat = ", ".join(kategori_pilih) if kategori_pilih else "semua"

    df_saring = saring_kubus_d3(df_kubus, negara_pilih, kategori_pilih)
    ring_b1, df_b1 = ringkas_b1(df_saring)
    df_bln = ringkas_bulanan(df_saring)

    if ring_b1["kosong_hasil"]:
        st.caption(f"Cakupan aktif: v{versi} | Negara: {t_neg} | Kategori: {t_kat} | Observasi: hasil kosong.")
        st.warning("Tidak ada baris kubus yang cocok dengan kombinasi filter aktif (hasil kosong, bukan nol).")
    else:
        st.caption(
            f"Cakupan aktif: v{versi} | Negara: {t_neg} | Kategori: {t_kat} | "
            f"Observasi: {format_bulat(ring_b1['total_kejadian'])} kejadian (baris asli S1)."
        )

        st.subheader("Musim kejadian per bulan (A2)")
        baris_puncak = df_bln.sort_values(by=["jumlah", "bulan"], ascending=[False, True]).iloc[0]
        m1, m2 = st.columns(2)
        m1.metric("Bulan terbanyak", str(baris_puncak["nama_bulan"]))
        m2.metric("Kejadian bulan terbanyak", format_bulat(int(baris_puncak["jumlah"])))
        st.bar_chart(pd.DataFrame({"Kejadian": df_bln["jumlah"].values}, index=df_bln["nama_bulan"].values))
        st.dataframe(df_bln, width="stretch", hide_index=True)

        st.subheader("Korban per pemicu dan kategori (B1)")
        b1_1, b1_2, b1_3, b1_4 = st.columns(4)
        b1_1.metric("Baris korban terisi", format_bulat(ring_b1["terisi"]))
        b1_2.metric("Korban lebih dari 0", format_bulat(ring_b1["berkorban"]))
        b1_3.metric("Korban bernilai 0", format_bulat(ring_b1["korban_nol"]))
        b1_4.metric("Korban kosong", format_bulat(ring_b1["kosong_korban"]))
        st.caption(
            f"Penyebut B1 hanya memakai {format_bulat(ring_b1['terisi'])} baris berkorban terisi "
            f"({format_bulat(ring_b1['berkorban'])} di antaranya lebih dari 0 dan "
            f"{format_bulat(ring_b1['korban_nol'])} bernilai 0). Sebanyak "
            f"{format_bulat(ring_b1['kosong_korban'])} baris korban kosong tidak dimasukkan sebagai nol."
        )
        st.dataframe(df_b1, width="stretch", hide_index=True)

    st.subheader("Akurasi lokasi per negara (B4)")
    df_b4 = ringkas_b4(df_ak, negara_pilih)
    if kategori_pilih:
        st.caption(
            "Kunci glc:v{n}:akurasi di Redis diindeks menurut kode negara dan kelas akurasi tanpa dimensi kategori, "
            "sehingga tabel B4 hanya menerapkan filter negara.".replace("{n}", str(versi))
        )
    if df_b4.empty:
        st.info("Tidak ada data akurasi lokasi untuk cakupan filter aktif (hasil kosong).")
    else:
        st.caption(
            f"Total observasi akurasi B4: {format_bulat(int(df_b4['jumlah'].sum()))} kejadian "
            f"pada {format_bulat(len(df_b4))} kode negara."
        )
        st.dataframe(df_b4, width="stretch", hide_index=True)
