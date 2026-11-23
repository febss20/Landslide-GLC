"""Halaman Ringkasan (D1): angka utama, tren tahun (A1) bersama sumber (B2), komposisi pemicu dan kategori, serta pencarian Q1."""
import pandas as pd
import streamlit as st

from dashboard import data

KOLOM_DETAIL_URUT = (
    ("event_id", "ID kejadian"),
    ("tanggal", "Tanggal (UTC)"),
    ("tahun", "Tahun"),
    ("kode", "Kode negara"),
    ("negara", "Nama negara"),
    ("kategori", "Kategori longsor"),
    ("pemicu", "Pemicu"),
    ("ukuran", "Ukuran"),
    ("korban", "Korban"),
    ("lat", "Lintang"),
    ("lon", "Bujur"),
    ("judul", "Judul"),
)


def format_bulat(nilai: int) -> str:
    """Format bilangan bulat dengan pemisah ribuan titik."""
    return f"{int(nilai):,}".replace(",", ".")


def saring_kubus(
    df: pd.DataFrame,
    tahun_pilih: list[int] | None = None,
    kategori_pilih: list[str] | None = None,
    pemicu_pilih: list[str] | None = None,
) -> pd.DataFrame:
    """Saring DataFrame kubus berdasarkan tahun, kategori, dan pemicu tanpa mengubah versi."""
    hasil = df
    if tahun_pilih:
        hasil = hasil[hasil["tahun"].isin(tahun_pilih)]
    if kategori_pilih:
        hasil = hasil[hasil["kategori"].isin(kategori_pilih)]
    if pemicu_pilih:
        hasil = hasil[hasil["pemicu"].isin(pemicu_pilih)]
    salinan = hasil.copy()
    salinan.attrs["versi"] = df.attrs.get("versi")
    return salinan


def ringkas_kubus(df: pd.DataFrame) -> dict:
    """Hitung angka utama D1 dari kubus tersaring, membedakan hasil kosong dari angka nol."""
    if df.empty:
        return {
            "kosong_hasil": True,
            "baris_kubus": 0,
            "total_kejadian": None,
            "total_korban": None,
            "total_terisi": None,
            "total_berkorban": None,
            "total_nol": None,
            "total_kosong_korban": None,
        }
    total_kejadian = int(df["jumlah"].sum())
    total_terisi = int(df["terisi"].sum())
    total_berkorban = int(df["berkorban"].sum())
    total_korban = int(df["korban"].sum()) if total_terisi > 0 else None
    return {
        "kosong_hasil": False,
        "baris_kubus": int(len(df)),
        "total_kejadian": total_kejadian,
        "total_korban": total_korban,
        "total_terisi": total_terisi,
        "total_berkorban": total_berkorban,
        "total_nol": total_terisi - total_berkorban,
        "total_kosong_korban": total_kejadian - total_terisi,
    }


def teks_filter_aktif(
    tahun_pilih: list[int] | None,
    kategori_pilih: list[str] | None,
    pemicu_pilih: list[str] | None,
) -> str:
    """Susun ringkasan teks filter aktif untuk ditampilkan pada cakupan halaman."""
    t_tahun = ", ".join(str(x) for x in sorted(tahun_pilih)) if tahun_pilih else "semua"
    t_kat = ", ".join(kategori_pilih) if kategori_pilih else "semua"
    t_pem = ", ".join(pemicu_pilih) if pemicu_pilih else "semua"
    return f"Tahun: {t_tahun} | Kategori: {t_kat} | Pemicu: {t_pem}"


def ringkas_per_tahun(df: pd.DataFrame, df_sumber: pd.DataFrame | None = None) -> pd.DataFrame:
    """Agregasi A1 per tahun dan gabungkan cakupan sumber B2 tanpa mengganti nilai kosong menjadi nol."""
    kolom = ["tahun", "jumlah", "korban", "terisi", "korban_kosong", "sumber"]
    if df.empty:
        return pd.DataFrame([], columns=kolom)
    per_tahun = (
        df.groupby("tahun", as_index=False)[["jumlah", "korban", "terisi"]]
        .sum()
        .sort_values(by="tahun")
        .reset_index(drop=True)
    )
    per_tahun["korban_kosong"] = per_tahun["jumlah"] - per_tahun["terisi"]
    if df_sumber is not None and not df_sumber.empty:
        per_tahun = per_tahun.merge(df_sumber[["tahun", "sumber"]], on="tahun", how="left")
    else:
        per_tahun["sumber"] = pd.NA
    return per_tahun[kolom]


def ringkas_per_kolom(df: pd.DataFrame, kolom: str) -> pd.DataFrame:
    """Agregasi jumlah kejadian, korban, dan baris korban terisi menurut satu kolom kubus."""
    if df.empty:
        return pd.DataFrame([], columns=[kolom, "jumlah", "korban", "terisi"])
    hasil = (
        df.groupby(kolom, as_index=False)[["jumlah", "korban", "terisi"]]
        .sum()
        .sort_values(by=["jumlah", kolom], ascending=[False, True])
        .reset_index(drop=True)
    )
    return hasil


def format_detail_kejadian(ev: dict) -> dict[str, str]:
    """Siapkan tampilan field satu kejadian Q1, membedakan field kosong dari nilai nol."""
    detail = {}
    for kunci, _ in KOLOM_DETAIL_URUT:
        if kunci in ev and ev[kunci] is not None and str(ev[kunci]) != "":
            detail[kunci] = str(ev[kunci])
        else:
            detail[kunci] = "Kosong (tidak tercatat)"
    return detail


def _validasi_versi(sumber_versi, versi_harapan: int, nama_sumber: str) -> None:
    if sumber_versi != versi_harapan:
        raise ValueError(
            f"Ketidakcocokan versi pada {nama_sumber}: label v{versi_harapan}, sumber v{sumber_versi}"
        )


def render(versi: int, r) -> None:
    st.header("Ringkasan")
    st.caption(
        f"Versi data: v{versi}. Analitik memakai baris asli katalog S1 hasil pemrosesan batch "
        "(bukan pemantauan kejadian langsung). Data kosong dibedakan dari angka nol."
    )

    df = data.kubus(versi, r=r)
    _validasi_versi(df.attrs.get("versi"), versi, "kubus")

    df_sumber = data.sumber(versi, r=r)
    _validasi_versi(df_sumber.attrs.get("versi"), versi, "sumber:tahun")

    if df.empty:
        st.warning(f"Kunci kubus untuk v{versi} belum tersedia di Redis (hasil kosong).")
    else:
        opsi_tahun = sorted(int(x) for x in df["tahun"].unique())
        opsi_kategori = sorted(str(x) for x in df["kategori"].unique())
        opsi_pemicu = sorted(str(x) for x in df["pemicu"].unique())

        k1, k2, k3 = st.columns(3)
        with k1:
            tahun_pilih = st.multiselect("Filter tahun", opsi_tahun, default=[], key="d1_tahun")
        with k2:
            kategori_pilih = st.multiselect("Filter kategori", opsi_kategori, default=[], key="d1_kategori")
        with k3:
            pemicu_pilih = st.multiselect("Filter pemicu", opsi_pemicu, default=[], key="d1_pemicu")

        df_saring = saring_kubus(df, tahun_pilih, kategori_pilih, pemicu_pilih)
        ring = ringkas_kubus(df_saring)
        label_filter = teks_filter_aktif(tahun_pilih, kategori_pilih, pemicu_pilih)

        if ring["kosong_hasil"]:
            st.caption(
                f"Cakupan aktif: v{versi} | {label_filter} | Observasi: hasil kosong (tidak ada baris cocok)."
            )
            st.warning(
                "Tidak ada kejadian yang cocok dengan kombinasi filter aktif. "
                "Hasil kosong dibedakan dari nilai nol."
            )
        else:
            st.caption(
                f"Cakupan aktif: v{versi} | {label_filter} | "
                f"Observasi: {format_bulat(ring['total_kejadian'])} kejadian dari "
                f"{format_bulat(ring['baris_kubus'])} kombinasi kubus (baris asli S1)."
            )

            m1, m2, m3, m4 = st.columns(4)
            m1.metric("Total kejadian", format_bulat(ring["total_kejadian"]))
            m2.metric(
                "Total korban",
                format_bulat(ring["total_korban"]) if ring["total_korban"] is not None else "Kosong",
            )
            m3.metric("Korban terisi", format_bulat(ring["total_terisi"]))
            m4.metric("Korban kosong", format_bulat(ring["total_kosong_korban"]))

            st.caption(
                f"Rincian korban terisi: {format_bulat(ring['total_berkorban'])} kejadian bernilai > 0 "
                f"dan {format_bulat(ring['total_nol'])} kejadian bernilai 0. "
                f"Sebanyak {format_bulat(ring['total_kosong_korban'])} kejadian tidak memiliki catatan korban "
                "(tidak dihitung sebagai nol)."
            )

            st.subheader("Tren per tahun (A1) dan cakupan sumber (B2)")
            df_tahun = ringkas_per_tahun(df_saring, df_sumber)
            c_tren, c_sumber = st.columns(2)
            with c_tren:
                st.caption("Jumlah kejadian tercatat per tahun (A1)")
                seri_kejadian = pd.DataFrame(
                    {"Kejadian": df_tahun["jumlah"].values},
                    index=df_tahun["tahun"].values,
                )
                st.line_chart(seri_kejadian)
            with c_sumber:
                st.caption("Jumlah sumber pelaporan berbeda per tahun 2007 sampai 2017 (B2)")
                df_sumber_tampil = df_sumber
                if tahun_pilih and not df_sumber_tampil.empty:
                    df_sumber_tampil = df_sumber_tampil[df_sumber_tampil["tahun"].isin(tahun_pilih)]
                if df_sumber_tampil.empty:
                    st.info("Tidak ada catatan cakupan sumber B2 pada rentang tahun terpilih (hasil kosong).")
                else:
                    seri_sumber = pd.DataFrame(
                        {"Sumber berbeda": df_sumber_tampil["sumber"].values},
                        index=df_sumber_tampil["tahun"].values,
                    )
                    st.line_chart(seri_sumber)
            st.caption(
                "Perubahan jumlah kejadian per tahun ditampilkan berdampingan dengan jumlah sumber pelaporan (B2) "
                "agar kenaikan pencatatan tidak ditafsirkan otomatis sebagai kenaikan kejadian nyata."
            )
            st.dataframe(df_tahun, width="stretch", hide_index=True)

            st.subheader("Komposisi pemicu dan kategori")
            df_pemicu = ringkas_per_kolom(df_saring, "pemicu")
            df_kategori = ringkas_per_kolom(df_saring, "kategori")
            c_pem, c_kat = st.columns(2)
            with c_pem:
                st.caption("Pemicu terbanyak (A5 dari kubus)")
                top_pem = df_pemicu.head(10)
                st.bar_chart(pd.DataFrame({"Kejadian": top_pem["jumlah"].values}, index=top_pem["pemicu"].values))
                st.dataframe(df_pemicu, width="stretch", hide_index=True)
            with c_kat:
                st.caption("Kategori longsor terbanyak (A1 dari kubus)")
                top_kat = df_kategori.head(10)
                st.bar_chart(pd.DataFrame({"Kejadian": top_kat["jumlah"].values}, index=top_kat["kategori"].values))
                st.dataframe(df_kategori, width="stretch", hide_index=True)
            st.caption(
                "Kunci kubus Redis mengindeks tahun, bulan, kode negara, kategori, dan pemicu. "
                "Nilai ukuran longsor tersedia pada rincian satu kejadian di bawah dan pada tabel agregat A5."
            )

    st.subheader("Cari satu kejadian (Q1)")
    eid_input = st.text_input(
        "Masukkan event_id",
        value="",
        placeholder="Contoh: 4924",
        key="d1_event_id",
    ).strip()

    if eid_input:
        ev = data.kejadian(versi, eid_input, r=r)
        if ev is None:
            st.warning(f"Kejadian dengan event_id {eid_input} tidak ditemukan pada v{versi} (hasil kosong).")
        else:
            _validasi_versi(ev.get("versi"), versi, f"ev:{eid_input}")
            detail = format_detail_kejadian(ev)
            q1, q2, q3 = st.columns(3)
            q1.metric("Event ID", detail["event_id"])
            q2.metric("Korban kejadian", detail["korban"])
            q3.metric("Negara", f"{detail['negara']} ({detail['kode']})")
            tabel_detail = pd.DataFrame(
                [{"Field": label, "Nilai": detail[kunci]} for kunci, label in KOLOM_DETAIL_URUT]
            )
            st.dataframe(tabel_detail, width="stretch", hide_index=True)
