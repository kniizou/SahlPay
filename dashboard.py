import json
from pathlib import Path

import pandas as pd
import streamlit as st

st.set_page_config(page_title="SahlPay | Conformité", layout="wide")
st.set_option("client.toolbarMode", "minimal")
st.title("SahlPay — Tableau de bord conformité")

dossier = Path(__file__).resolve().parent
fichier = dossier / "data" / "dashboard.json"

if not fichier.is_file():
    st.error("Fichier data/dashboard.json introuvable. Relance l’export dans le notebook 05.")
    st.stop()

donnees = json.loads(fichier.read_text(encoding="utf-8"))

kpi = pd.DataFrame(donnees["kpi"])
rejets = pd.DataFrame(donnees["rejets"])
sessions = pd.DataFrame(donnees["sessions"])
alertes = pd.DataFrame(donnees["alertes"])

villes = sorted(set(kpi["city"]) | set(rejets["city"]))
selection = st.multiselect("Villes à afficher", villes, default=villes)

onglet_kpi, onglet_rejets, onglet_sessions, onglet_alertes = st.tabs(
    ["Transactions", "Taux de rejet", "Sessions par appareil", "Alertes"]
)

with onglet_kpi:
    choix = kpi[kpi["city"].isin(selection)].copy()
    choix["debut"] = pd.to_datetime(choix["debut"], utc=True)
    choix["fin"] = pd.to_datetime(choix["fin"], utc=True)
    choix["montant_total_mad"] = pd.to_numeric(choix["montant_total_mad"])
    choix["jour"] = choix["debut"].dt.strftime("%Y-%m-%d")

    jours = sorted(choix["jour"].unique(), reverse=True)

    if not jours:
        st.info("Sélectionne au moins une ville pour afficher les transactions.")
    else:
        jour = st.selectbox("Journée à afficher (UTC)", jours)

        journee = choix.loc[choix["jour"] == jour].copy()
        journee = journee.sort_values(["debut", "city"])
        journee["Tranche (UTC)"] = (
            journee["debut"].dt.strftime("%H:%M")
            + "–"
            + journee["fin"].dt.strftime("%H:%M")
        )

        st.subheader("Montants des transactions abouties par ville")
        st.bar_chart(
            journee,
            x="Tranche (UTC)",
            y="montant_total_mad",
            color="city",
            stack=False,
            y_label="Montant en MAD",
        )

        st.dataframe(
            journee[["Tranche (UTC)", "city", "nombre_evenements", "montant_total_mad"]],
            hide_index=True,
        )

with onglet_rejets:
    st.caption("Taux de rejet en % sur des fenêtres de 10 minutes, décalées de 5 minutes.")
    st.dataframe(rejets[rejets["city"].isin(selection)], hide_index=True)

with onglet_sessions:
    st.dataframe(
        sessions.sort_values("nombre_transactions", ascending=False),
        hide_index=True,
    )

with onglet_alertes:
    st.metric("Alertes de graphe", len(alertes))
    st.dataframe(alertes, hide_index=True)

    image = dossier / "appareil_partage.png"
    if image.is_file():
        st.image(str(image), caption="Sous-graphe d’un appareil partagé")