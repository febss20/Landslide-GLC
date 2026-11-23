"""Halaman Negara (D2): 15 negara teratas (A3), ringkasan satu negara (Q3), 20 terbaru (Q3), dan 10 paling mematikan (A4, Q2)."""
import pandas as pd
import streamlit as st

from dashboard import data


def format_bulat(nilai: int) -> str:
    """Format bilangan bulat dengan pemisah ribuan titik."""
    return f"{int(nilai):,}".replace(",", ".")


def label_negara(kode: str) -> str:
    """Tampilkan kode XX sebagai Tanpa negara agar tidak tercampur dengan peringkat negara sah."""
    return "Tanpa negara" if kode == "XX" else str(kode)


def _validasi_versi(sumber_versi, versi_harapan: int, nama_sumber: str) -> None:
    if sumber_versi != versi_harapan:
        raise ValueError(
            f"Ketidakcocokan versi pada {nama_sumber}: label v{versi_harapan}, sumber v{sumber_versi}"
        )


def pisah_peringkat_dan_xx(df_neg: pd.DataFrame) -> tuple[pd.DataFrame, dict | None]:
    """Pisahkan baris XX (Tanpa negara) dari peringkat negara sah dan ambil 15 teratas."""
    kolom = ["peringkat", "kode", "label", "jumlah", "korban"]
    if df_neg.empty:
        return pd.DataFrame([], columns=kolom), None

    baris_xx = df_neg[df_neg["kode"] == "XX"]
    info_xx = None
    if not baris_xx.empty:
        info_xx = {
            "kode": "XX",
            "label": "Tanpa negara",
            "jumlah": int(baris_xx["jumlah"].sum()),
            "korban": int(baris_xx["korban"].sum()),
        }

    sah = df_neg[df_neg["kode"] != "XX"].sort_values(by=["jumlah", "kode"], ascending=[False, True]).head(15).copy()
    if sah.empty:
        return pd.DataFrame([], columns=kolom), info_xx
    sah["peringkat"] = list(range(1, len(sah) + 1))
    sah["label"] = [label_negara(k) for k in sah["kode"]]
    return sah[kolom].reset_index(drop=True), info_xx


def ringkas_negara_dari_kubus(df_kubus: pd.DataFrame, tahun_pilih: list[int]) -> pd.DataFrame:
    """Hitung ringkasan per kode negara dari kubus saat filter tahun aktif."""
    kolom = ["kode", "jumlah", "korban", "terisi"]
    if df_kubus.empty:
        return pd.DataFrame([], columns=kolom)
    saring = df_kubus[df_kubus["tahun"].isin(tahun_pilih)] if tahun_pilih else df_kubus
    if saring.empty:
        return pd.DataFrame([], columns=kolom)
    return (
        saring.groupby("kode", as_index=False)[["jumlah", "korban", "terisi"]]
        .sum()
        .sort_values(by=["jumlah", "kode"], ascending=[False, True])
        .reset_index(drop=True)
    )


def tabel_daftar_ev(daftar_ev: list[dict], pakai_peringkat: bool = False) -> pd.DataFrame:
    """Ubah daftar dict kejadian Redis menjadi DataFrame rapi tanpa mengubah nilai kosong menjadi nol."""
    kolom = (["peringkat"] if pakai_peringkat else []) + ["event_id", "kode", "negara_label", "tanggal", "tahun", "kategori", "pemicu", "korban", "judul"]
    if not daftar_ev:
        return pd.DataFrame([], columns=kolom)
    baris = []
    for idx, ev in enumerate(daftar_ev, 1):
        kd = ev.get("kode") or "XX"
        korban_raw = ev.get("korban")
        korban_tampil = str(korban_raw) if korban_raw is not None and str(korban_raw) != "" else "Kosong (tidak tercatat)"
        item = {
            "event_id": ev.get("event_id"),
            "kode": kd,
            "negara_label": label_negara(kd),
            "tanggal": ev.get("tanggal") or "Kosong",
            "tahun": ev.get("tahun") or "Kosong",
            "kategori": ev.get("kategori") or "Kosong",
            "pemicu": ev.get("pemicu") or "Kosong",
            "korban": korban_tampil,
            "judul": ev.get("judul") or "Kosong",
        }
        if pakai_peringkat:
            item["peringkat"] = idx
        baris.append(item)
    return pd.DataFrame(baris, columns=kolom)


def render(versi: int, r) -> None:
    st.header("Negara")
    st.caption(
        f"Versi data: v{versi}. Analitik memakai baris asli katalog S1 hasil pemrosesan batch "
        "(bukan pemantauan kejadian langsung). Kode negara kosong (XX) ditampilkan terpisah sebagai "
        "Tanpa negara dan tidak ikut peringkat. Data kosong dibedakan dari angka nol."
    )

    df_neg = data.semua_negara(versi, r=r)
    _validasi_versi(df_neg.attrs.get("versi"), versi, "semua_negara")

    df_kubus = data.kubus(versi, r=r)
    _validasi_versi(df_kubus.attrs.get("versi"), versi, "kubus")

    if df_neg.empty and df_kubus.empty:
        st.warning(f"Kunci ringkasan negara untuk v{versi} belum tersedia di Redis (hasil kosong).")
        return

    opsi_tahun = sorted(int(x) for x in df_kubus["tahun"].unique()) if not df_kubus.empty else []
    opsi_kode = sorted(str(x) for x in df_neg["kode"].unique()) if not df_neg.empty else sorted(str(x) for x in df_kubus["kode"].unique())
    indeks_bawaan = opsi_kode.index("ID") if "ID" in opsi_kode else 0

    c_neg, c_thn = st.columns(2)
    with c_neg:
        kode_pilih = st.selectbox(
            "Filter negara (Q3 dan Q2 negara)",
            opsi_kode,
            index=indeks_bawaan,
            format_func=lambda k: f"{k} (Tanpa negara)" if k == "XX" else k,
            key="d2_negara",
        )
    with c_thn:
        tahun_pilih = st.multiselect("Filter tahun", opsi_tahun, default=[], key="d2_tahun")

    teks_tahun = ", ".join(str(x) for x in sorted(tahun_pilih)) if tahun_pilih else "semua"
    if tahun_pilih:
        df_dasar = ringkas_negara_dari_kubus(df_kubus, tahun_pilih)
        sumber_ket = "kubus tersaring tahun"
    else:
        df_dasar = df_neg
        sumber_ket = "kunci ringkasan negara (glc:v{n}:country:*)"

    total_obs = int(df_dasar["jumlah"].sum()) if not df_dasar.empty else 0
    st.caption(
        f"Cakupan aktif: v{versi} | Negara terpilih: {kode_pilih} ({label_negara(kode_pilih)}) | "
        f"Tahun: {teks_tahun} | Observasi: "
        f"{format_bulat(total_obs) + ' kejadian (baris asli S1)' if not df_dasar.empty else 'hasil kosong'} "
        f"| Sumber: {sumber_ket.replace('{n}', str(versi))}."
    )

    st.subheader("15 negara teratas (A3)")
    top15, info_xx = pisah_peringkat_dan_xx(df_dasar)
    if top15.empty:
        st.warning("Tidak ada negara sah pada kombinasi filter aktif (hasil kosong, bukan nol).")
    else:
        st.bar_chart(pd.DataFrame({"Kejadian": top15["jumlah"].values}, index=top15["kode"].values))
        st.dataframe(top15, width="stretch", hide_index=True)

    if info_xx is not None:
        st.caption(
            f"Tanpa negara (XX, tidak ikut peringkat): {format_bulat(info_xx['jumlah'])} kejadian "
            f"dan {format_bulat(info_xx['korban'])} korban tercatat."
        )
    else:
        st.caption("Tanpa negara (XX): tidak ada baris kosong kode negara pada cakupan filter aktif.")

    st.subheader(f"Ringkasan satu negara: {kode_pilih} ({label_negara(kode_pilih)}) (Q3)")
    if not tahun_pilih:
        ring_neg = data.negara(versi, kode_pilih, r=r)
        if not ring_neg:
            st.warning(f"Ringkasan Redis untuk negara {kode_pilih} pada v{versi} tidak ditemukan (hasil kosong).")
        else:
            _validasi_versi(ring_neg.get("versi"), versi, f"country:{kode_pilih}")
            m1, m2, m3 = st.columns(3)
            m1.metric("Negara terpilih", label_negara(kode_pilih))
            m2.metric("Jumlah kejadian negara", format_bulat(ring_neg["jumlah"]))
            m3.metric("Total korban negara", format_bulat(ring_neg["korban"]))

            pemicu_map = ring_neg.get("pemicu") or {}
            if pemicu_map:
                df_pem = (
                    pd.DataFrame([{"pemicu": k, "jumlah": int(v)} for k, v in pemicu_map.items()])
                    .sort_values(by=["jumlah", "pemicu"], ascending=[False, True])
                    .reset_index(drop=True)
                )
                st.dataframe(df_pem, width="stretch", hide_index=True)
    else:
        sub = df_kubus[(df_kubus["kode"] == kode_pilih) & (df_kubus["tahun"].isin(tahun_pilih))]
        if sub.empty:
            st.warning(
                f"Tidak ada kejadian untuk {kode_pilih} pada tahun {teks_tahun} (hasil kosong, dibedakan dari nol)."
            )
        else:
            jml_sub = int(sub["jumlah"].sum())
            terisi_sub = int(sub["terisi"].sum())
            korban_sub = int(sub["korban"].sum()) if terisi_sub > 0 else None
            m1, m2, m3 = st.columns(3)
            m1.metric("Negara terpilih", label_negara(kode_pilih))
            m2.metric("Jumlah kejadian negara", format_bulat(jml_sub))
            m3.metric(
                "Total korban negara",
                format_bulat(korban_sub) if korban_sub is not None else "Kosong",
            )
            df_pem = (
                sub.groupby("pemicu", as_index=False)[["jumlah", "korban", "terisi"]]
                .sum()
                .sort_values(by=["jumlah", "pemicu"], ascending=[False, True])
                .reset_index(drop=True)
            )
            st.dataframe(df_pem, width="stretch", hide_index=True)

    st.subheader(f"20 kejadian terakhir untuk {kode_pilih} (Q3)")
    daftar_terbaru = data.terbaru(versi, kode_pilih, n=20, r=r)
    for item in daftar_terbaru:
        _validasi_versi(item.get("versi"), versi, f"recent:{kode_pilih}")
    if tahun_pilih:
        tahun_str = {str(t) for t in tahun_pilih}
        daftar_terbaru = [ev for ev in daftar_terbaru if str(ev.get("tahun", "")) in tahun_str]
        st.caption("Daftar 20 terbaru disaring dari indeks glc:v{n}:recent:{kode} menurut tahun aktif.".replace("{n}", str(versi)).replace("{kode}", kode_pilih))
    df_terbaru = tabel_daftar_ev(daftar_terbaru, pakai_peringkat=False)
    if df_terbaru.empty:
        st.info("Tidak ada kejadian terbaru pada cakupan filter aktif (hasil kosong).")
    else:
        st.dataframe(df_terbaru, width="stretch", hide_index=True)

    st.subheader("10 kejadian paling mematikan (A4, Q2)")
    c_glob, c_loc = st.columns(2)
    with c_glob:
        st.caption(f"10 paling mematikan global (v{versi})")
        top_global = data.top(versi, kode=None, n=10, r=r)
        for item in top_global:
            _validasi_versi(item.get("versi"), versi, "top:fatal")
        df_top_g = tabel_daftar_ev(top_global, pakai_peringkat=True)
        if df_top_g.empty:
            st.info("Daftar 10 paling mematikan global kosong.")
        else:
            st.dataframe(df_top_g, width="stretch", hide_index=True)
    with c_loc:
        st.caption(f"10 paling mematikan negara {kode_pilih} (v{versi})")
        top_negara = data.top(versi, kode=kode_pilih, n=10, r=r)
        for item in top_negara:
            _validasi_versi(item.get("versi"), versi, f"top:fatal:{kode_pilih}")
        df_top_n = tabel_daftar_ev(top_negara, pakai_peringkat=True)
        if df_top_n.empty:
            st.info(f"Daftar 10 paling mematikan untuk {kode_pilih} kosong (tidak ada baris berkorban terisi).")
        else:
            st.dataframe(df_top_n, width="stretch", hide_index=True)
