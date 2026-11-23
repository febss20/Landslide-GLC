"""Halaman Versi data (D5): perbandingan v0 dan v5 (B3) beserta batas inferensi R1 dan simulasi R3 sampai R5."""
import pandas as pd
import streamlit as st

from dashboard import data

URUTAN_RINGKASAN_B3 = (
    ("negara_kosong", "Negara kosong (XX)", "negara_kosong_v0", "negara_kosong_v5"),
    ("test", "Penanda test", "test_v0", "test_v5"),
    ("exact", "Akurasi exact", "exact_v0", "exact_v5"),
    ("korban", "Total korban", "korban_v0", "korban_v5"),
    ("pemicu_unknown", "Pemicu unknown", "pemicu_unknown_v0", "pemicu_unknown_v5"),
)


def format_bulat(nilai: int) -> str:
    tanda = "-" if int(nilai) < 0 else ""
    return tanda + f"{abs(int(nilai)):,}".replace(",", ".")


def format_selisih(nilai: int) -> str:
    n = int(nilai)
    if n > 0:
        return "+" + format_bulat(n)
    return format_bulat(n)


def _validasi_versi(sumber_versi, versi_harapan: int, nama_sumber: str) -> None:
    if sumber_versi != versi_harapan:
        raise ValueError(
            f"Ketidakcocokan versi pada {nama_sumber}: label v{versi_harapan}, sumber v{sumber_versi}"
        )


def tabel_ringkasan_b3(isi: dict) -> pd.DataFrame:
    """Susun tabel ringkasan B3 dari glc:selisih:v0:v5 sesuai struktur results/analitik/b3.csv."""
    kolom = ["ukuran", "keterangan", "nilai_v0", "nilai_v5", "selisih"]
    if not isi:
        return pd.DataFrame([], columns=kolom)
    baris = []
    if "baris_berubah" in isi:
        bb = int(isi["baris_berubah"])
        baris.append({
            "ukuran": "baris_berubah",
            "keterangan": "Baris berubah (R1 sampai R5)",
            "nilai_v0": 0,
            "nilai_v5": bb,
            "selisih": bb,
        })
    for kode, ket, k0, k5 in URUTAN_RINGKASAN_B3:
        if k0 in isi and k5 in isi:
            v0 = int(isi[k0])
            v5 = int(isi[k5])
            baris.append({
                "ukuran": kode,
                "keterangan": ket,
                "nilai_v0": v0,
                "nilai_v5": v5,
                "selisih": v5 - v0,
            })
    return pd.DataFrame(baris, columns=kolom)


def banding_negara(df_v0: pd.DataFrame, df_v5: pd.DataFrame) -> pd.DataFrame:
    """Bandingkan jumlah kejadian dan korban per negara antara v0 dan v5."""
    kolom = ["kode", "label", "jumlah_v0", "jumlah_v5", "selisih_jumlah", "korban_v0", "korban_v5", "selisih_korban"]
    if df_v0.empty or df_v5.empty:
        return pd.DataFrame([], columns=kolom)
    p0 = {r["kode"]: (int(r["jumlah"]), int(r["korban"])) for _, r in df_v0.iterrows()}
    p5 = {r["kode"]: (int(r["jumlah"]), int(r["korban"])) for _, r in df_v5.iterrows()}
    semua_kode = sorted(set(p0) | set(p5))
    baris = []
    for k in semua_kode:
        j0, k0 = p0.get(k, (0, 0))
        j5, k5 = p5.get(k, (0, 0))
        baris.append({
            "kode": k,
            "label": "Tanpa negara" if k == "XX" else k,
            "jumlah_v0": j0,
            "jumlah_v5": j5,
            "selisih_jumlah": j5 - j0,
            "korban_v0": k0,
            "korban_v5": k5,
            "selisih_korban": k5 - k0,
        })
    df = pd.DataFrame(baris, columns=kolom)
    df["abs_selisih"] = df["selisih_jumlah"].abs() + df["selisih_korban"].abs()
    return df.sort_values(by=["abs_selisih", "jumlah_v5", "kode"], ascending=[False, False, True])[kolom].reset_index(drop=True)


def banding_pemicu(df_k0: pd.DataFrame, df_k5: pd.DataFrame) -> pd.DataFrame:
    """Bandingkan jumlah kejadian per pemicu antara v0 dan v5."""
    kolom = ["pemicu", "jumlah_v0", "jumlah_v5", "selisih_jumlah"]
    if df_k0.empty or df_k5.empty:
        return pd.DataFrame([], columns=kolom)
    g0 = df_k0.groupby("pemicu")["jumlah"].sum().to_dict()
    g5 = df_k5.groupby("pemicu")["jumlah"].sum().to_dict()
    baris = []
    for pem in sorted(set(g0) | set(g5)):
        v0 = int(g0.get(pem, 0))
        v5 = int(g5.get(pem, 0))
        baris.append({
            "pemicu": str(pem),
            "jumlah_v0": v0,
            "jumlah_v5": v5,
            "selisih_jumlah": v5 - v0,
        })
    df = pd.DataFrame(baris, columns=kolom)
    df["abs_selisih"] = df["selisih_jumlah"].abs()
    return df.sort_values(by=["abs_selisih", "jumlah_v5", "pemicu"], ascending=[False, False, True])[kolom].reset_index(drop=True)


def render(versi: int, r) -> None:
    st.header("Versi data")
    st.caption(
        f"Versi sidebar aktif: v{versi}. Halaman ini membandingkan v0 terhadap v5 pada baris asli katalog S1 "
        "hasil pemrosesan batch (bukan pemantauan kejadian langsung dan bukan A/B testing pengguna). "
        "Data kosong dibedakan dari angka nol."
    )
    st.info(
        "Batas penafsiran revisi (D33): R1 adalah inferensi kode negara berbasis koordinat dengan jarak "
        "paling jauh 100 km (masih menyisakan baris kosong di luar batas). R2 menangani penanda test menjadi glc. "
        "R3 sampai R5 adalah revisi simulasi deterministik (bukan perbaikan lapangan nyata), sehingga besaran "
        "perubahannya tidak boleh ditafsirkan sebagai perubahan bencana di lapangan."
    )

    isi = data.selisih(r=r)
    if not isi:
        st.warning("Kunci perbandingan glc:selisih:v0:v5 belum tersedia di Redis (hasil kosong).")
        return

    df_b3 = tabel_ringkasan_b3(isi)
    st.caption(
        f"Cakupan aktif: perbandingan v0 terhadap v5 | Observasi: 11.033 baris asli S1 pada kedua versi "
        f"({format_bulat(isi.get('baris_berubah', 0))} baris berubah di gabungan R1 sampai R5)."
    )

    m1, m2, m3, m4 = st.columns(4)
    if "negara_kosong_v0" in isi and "negara_kosong_v5" in isi:
        m1.metric(
            "Negara kosong (v0 -> v5)",
            f"{format_bulat(isi['negara_kosong_v0'])} -> {format_bulat(isi['negara_kosong_v5'])}",
            delta=format_selisih(int(isi["negara_kosong_v5"]) - int(isi["negara_kosong_v0"])),
        )
    if "test_v0" in isi and "test_v5" in isi:
        m2.metric(
            "Penanda test (v0 -> v5)",
            f"{format_bulat(isi['test_v0'])} -> {format_bulat(isi['test_v5'])}",
            delta=format_selisih(int(isi["test_v5"]) - int(isi["test_v0"])),
        )
    if "korban_v0" in isi and "korban_v5" in isi:
        sel_korban = int(isi["korban_v5"]) - int(isi["korban_v0"])
        m3.metric(
            "Total korban (v0 -> v5)",
            f"{format_bulat(isi['korban_v0'])} -> {format_bulat(isi['korban_v5'])}",
            delta=format_selisih(sel_korban),
        )
    if "baris_berubah" in isi:
        m4.metric("Baris berubah (R1..R5)", format_bulat(isi["baris_berubah"]))

    st.subheader("Ringkasan perbandingan v0 dan v5 (B3)")
    st.dataframe(df_b3, width="stretch", hide_index=True)

    st.subheader("Rincian pembanding per ukuran")
    pilihan = st.selectbox(
        "Pilih ukuran pembanding",
        ["negara", "pemicu", "korban"],
        key="d5_ukuran",
    )

    tersedia = data.daftar_versi(r=r)
    if 0 not in tersedia or 5 not in tersedia:
        st.info(
            f"Rincian pembanding memerlukan v0 dan v5 di Redis. Versi tersedia saat ini: {tersedia}."
        )
        return

    if pilihan in ("negara", "korban"):
        df_n0 = data.semua_negara(0, r=r)
        df_n5 = data.semua_negara(5, r=r)
        _validasi_versi(df_n0.attrs.get("versi"), 0, "semua_negara v0")
        _validasi_versi(df_n5.attrs.get("versi"), 5, "semua_negara v5")
        df_cmp = banding_negara(df_n0, df_n5)
        if pilihan == "negara":
            st.caption("Perubahan jumlah kejadian per kode negara akibat inferensi R1 (jarak paling jauh 100 km).")
            st.dataframe(df_cmp[["kode", "label", "jumlah_v0", "jumlah_v5", "selisih_jumlah"]], width="stretch", hide_index=True)
        else:
            st.caption(
                "Perubahan total korban per kode negara akibat gabungan inferensi negara R1 dan simulasi korban R4. "
                "Selisih total global berasal dari baris korban B3."
            )
            st.dataframe(df_cmp[["kode", "label", "korban_v0", "korban_v5", "selisih_korban"]], width="stretch", hide_index=True)
    else:
        df_k0 = data.kubus(0, r=r)
        df_k5 = data.kubus(5, r=r)
        _validasi_versi(df_k0.attrs.get("versi"), 0, "kubus v0")
        _validasi_versi(df_k5.attrs.get("versi"), 5, "kubus v5")
        df_pem = banding_pemicu(df_k0, df_k5)
        st.caption("Perubahan jumlah kejadian per pemicu akibat simulasi R5 (1.103 baris S1 menjadi unknown).")
        st.dataframe(df_pem, width="stretch", hide_index=True)
