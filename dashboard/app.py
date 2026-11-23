"""Titik masuk dashboard Streamlit UAS (T7, Storage Engineer A).

Navigasi lima halaman (D1 sampai D5) dan pilihan versi di sidebar.
Hanya membaca Redis pada database UAS (bawaan 1).
"""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import streamlit as st

from dashboard import data
from dashboard.halaman import negara, pelaporan, pola, ringkasan, versi

HALAMAN = {
    "Ringkasan": ringkasan,
    "Negara": negara,
    "Pola dan keterkaitan": pola,
    "Pelaporan": pelaporan,
    "Versi data": versi,
}

st.set_page_config(page_title="Katalog Longsor NASA GLC", layout="wide")
st.title("Katalog Longsor NASA GLC")

r = data.koneksi()
daftar = data.daftar_versi(r=r)
aktif = data.versi_aktif(r=r)

st.sidebar.header("Navigasi")
halaman_dipilih = st.sidebar.radio("Halaman", list(HALAMAN.keys()), key="nav_halaman")

if not daftar:
    st.sidebar.warning("Belum ada kunci kubus (glc:v0:kubus atau glc:v5:kubus) di Redis.")
    st.info("Data agregat belum tersedia di Redis. Muat S1 dengan opsi --agregat lebih dulu.")
else:
    opsi_versi = [f"v{v}" for v in daftar]
    indeks_bawaan = daftar.index(aktif) if aktif in daftar else len(daftar) - 1
    label_versi = st.sidebar.selectbox("Versi data", opsi_versi, index=indeks_bawaan, key="pilih_versi")
    versi_dipilih = int(label_versi[1:])
    st.sidebar.caption(
        f"Versi aktif (glc:current): v{aktif}" if aktif is not None else "Versi aktif (glc:current): belum ditetapkan"
    )
    st.sidebar.caption("Hasil pemrosesan batch pada baris asli S1, bukan pemantauan langsung.")
    HALAMAN[halaman_dipilih].render(versi_dipilih, r)
