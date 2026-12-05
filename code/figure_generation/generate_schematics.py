"""
Generate publication-grade vector schematics (SVG, PDF, 300-dpi PNG) for:
  - Fig. 1: Adaptive architecture selection for hierarchical IoT key management
  - Fig. 2: Adaptive Babirusa search and sequential Family cooperation

Pure programmatic Matplotlib vector graphics (zero generative-AI imagery).
Styled to harmonize with Springer Nature / Discover Artificial Intelligence figures.
"""

import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch

# Global typography & vector-export settings
plt.rcParams.update({
    "font.family": "sans-serif",
    "font.sans-serif": ["Arial", "DejaVu Sans"],
    "mathtext.fontset": "dejavusans",
    "svg.fonttype": "none",      # Keep text editable in SVG
    "pdf.fonttype": 42,          # Embed TrueType fonts in PDF
    "axes.edgecolor": "none",
})

# Harmonized colorblind-friendly Springer Nature scientific palette
C = {
    "navy":        "#1B365D",
    "navy_bg":     "#EEF3F9",
    "blue":        "#245E8F",
    "blue_bg":     "#F0F6FB",
    "teal":        "#1D6F68",
    "teal_bg":     "#EDF7F6",
    "amber":       "#B45309",
    "amber_bg":    "#FDF6EC",
    "amber_line":  "#C26A1A",
    "indigo":      "#433878",
    "indigo_bg":   "#F3F1FA",
    "slate_dark":  "#1E293B",
    "slate_mid":   "#475569",
    "slate_light": "#CBD5E1",
    "slate_bg":    "#F8FAFC",
    "white":       "#FFFFFF",
    "border":      "#94A3B8",
}


def draw_card(ax, x, y, w, h, fc, ec, lw=1.2, r=0.14, ls="-", zorder=2, shadow=False):
    if shadow:
        sh = FancyBboxPatch(
            (x + 0.035, y - 0.045), w, h,
            boxstyle=f"round,pad=0.0,rounding_size={r}",
            facecolor="#0F172A", edgecolor="none", alpha=0.05, zorder=zorder - 0.2
        )
        ax.add_patch(sh)
    box = FancyBboxPatch(
        (x, y), w, h,
        boxstyle=f"round,pad=0.0,rounding_size={r}",
        facecolor=fc, edgecolor=ec, linewidth=lw, linestyle=ls, zorder=zorder
    )
    ax.add_patch(box)
    return box


def draw_header_badge(ax, x, y, w, h, text, fc, tc="#FFFFFF", fontsize=7.5, zorder=5):
    badge = FancyBboxPatch(
        (x, y), w, h,
        boxstyle="round,pad=0.0,rounding_size=0.08",
        facecolor=fc, edgecolor="none", zorder=zorder
    )
    ax.add_patch(badge)
    ax.text(
        x + w / 2, y + h / 2, text,
        ha="center", va="center", fontsize=fontsize, fontweight="bold",
        color=tc, zorder=zorder + 0.5
    )


def draw_arrow(ax, p1, p2, color="#334155", lw=1.35, ls="-", rad=0.0,
               style="-|>", ms=10.5, zorder=4, shrinkA=0, shrinkB=0):
    arr = FancyArrowPatch(
        p1, p2,
        connectionstyle=f"arc3,rad={rad}",
        arrowstyle=f"{style},head_length={ms*0.58},head_width={ms*0.36}",
        color=color, linewidth=lw, linestyle=ls,
        shrinkA=shrinkA, shrinkB=shrinkB, zorder=zorder,
        mutation_scale=1.0
    )
    ax.add_patch(arr)
    return arr


def draw_polyline_arrow(ax, pts, color="#334155", lw=1.35, ls="-", ms=10.5, zorder=4):
    if len(pts) < 2:
        return
    if len(pts) > 2:
        xs = [p[0] for p in pts[:-1]]
        ys = [p[1] for p in pts[:-1]]
        ax.plot(xs, ys, color=color, linewidth=lw, linestyle=ls,
                solid_capstyle="round", solid_joinstyle="round", zorder=zorder)
    draw_arrow(ax, pts[-2], pts[-1], color=color, lw=lw, ls=ls, ms=ms, zorder=zorder)


# =============================================================================
# FIGURE 1: Adaptive architecture selection for hierarchical IoT key management
# =============================================================================
def build_fig1(out_dir):
    fig, ax = plt.subplots(figsize=(11.4, 7.2), dpi=300)
    ax.set_xlim(0, 14.0)
    ax.set_ylim(0, 8.8)
    ax.axis("off")
    fig.patch.set_facecolor(C["white"])

    # Outer containers
    lx, ly, lw_c, lh_c = 0.30, 0.90, 5.72, 6.86
    draw_card(ax, lx, ly, lw_c, lh_c, fc=C["slate_bg"], ec=C["border"], lw=1.1, r=0.18, zorder=1)
    ax.text(lx + 0.22, ly + lh_c - 0.22, "Sequential Architecture Controller",
            fontsize=10.4, fontweight="bold", color=C["navy"], va="top", ha="left", zorder=3)
    ax.text(lx + 0.22, ly + lh_c - 0.49,
            "Invoked at decision epochs (0, 12, 24, 36 s); shared across adaptive methods",
            fontsize=7.4, color=C["slate_mid"], va="top", ha="left", zorder=3)

    rx, ry, rw_c, rh_c = 7.02, 0.90, 5.64, 6.86
    draw_card(ax, rx, ry, rw_c, rh_c, fc=C["slate_bg"], ec=C["border"], lw=1.1, r=0.18, zorder=1)
    ax.text(rx + 0.22, ry + rh_c - 0.22, "Hierarchical BFT-Style Key-Management Service",
            fontsize=10.4, fontweight="bold", color=C["navy"], va="top", ha="left", zorder=3)
    ax.text(rx + 0.22, ry + rh_c - 0.49,
            "Concurrent per-chain FIFO servers; unchanged PBFT-style voting rules",
            fontsize=7.4, color=C["slate_mid"], va="top", ha="left", zorder=3)

    # -------------------------------------------------------------------------
    # LEFT SIDE: 4 CONTROLLER STEPS
    # -------------------------------------------------------------------------
    bx = 0.88
    bw = 4.92

    # Step 1
    y1, h1 = 5.88, 1.06
    draw_card(ax, bx, y1, bw, h1, fc=C["white"], ec=C["blue"], lw=1.25, r=0.12, zorder=3, shadow=True)
    draw_header_badge(ax, bx + 0.14, y1 + h1 - 0.30, 0.62, 0.21, "Step 1", C["blue"], fontsize=7.2)
    ax.text(bx + 0.86, y1 + h1 - 0.195, "Observe Public Snapshot & Queue State",
            fontsize=8.7, fontweight="bold", color=C["slate_dark"], va="center", ha="left", zorder=4)
    ax.text(bx + 0.16, y1 + 0.42,
            "• Site rates & coordinates, link/CPU parameters, validator responsiveness\n"
            "• Observable queues, in-flight packets & release timers (no future inputs)",
            fontsize=7.15, color=C["slate_mid"], va="center", ha="left", linespacing=1.42, zorder=4)

    # Step 2
    y2, h2 = 4.38, 1.08
    draw_card(ax, bx, y2, bw, h2, fc=C["white"], ec=C["blue"], lw=1.25, r=0.12, zorder=3, shadow=True)
    draw_header_badge(ax, bx + 0.14, y2 + h2 - 0.30, 0.62, 0.21, "Step 2", C["blue"], fontsize=7.2)
    ax.text(bx + 0.86, y2 + h2 - 0.195, "Preliminary Assessment & Domain Selection",
            fontsize=8.7, fontweight="bold", color=C["slate_dark"], va="center", ha="left", zorder=4)
    ax.text(bx + 0.16, y2 + 0.43,
            "• Evaluate incumbent + up to 6 fixed candidates (leaders, sizing, hubs, counts)\n"
            "• Select minimal domain (fixed topology, fixed counts, unrestricted) or omit",
            fontsize=7.15, color=C["slate_mid"], va="center", ha="left", linespacing=1.42, zorder=4)

    # Step 3
    y3, h3 = 2.72, 1.24
    draw_card(ax, bx, y3, bw, h3, fc=C["blue_bg"], ec=C["navy"], lw=1.55, r=0.12, zorder=3, shadow=True)
    draw_header_badge(ax, bx + 0.14, y3 + h3 - 0.30, 0.62, 0.21, "Step 3", C["navy"], fontsize=7.2)
    ax.text(bx + 0.86, y3 + h3 - 0.195, "Babirusa Architecture Search  (Fig. 2)",
            fontsize=8.8, fontweight="bold", color=C["navy"], va="center", ha="left", zorder=4)
    ax.text(bx + 0.16, y3 + 0.49,
            "• Joint decisions: $x = (S, R, a, b, h, n, l)$ under $U(x) \\leq U_{\\max}$, util. $< 0.95$\n"
            "• Recovery-aware objective: $F(x) = F_0(x; z_e) + A(P(x), \\rho_x, H)$\n"
            "• Bounded multi-family search under soft 80 ms CPU allowance",
            fontsize=7.15, color=C["slate_dark"], va="center", ha="left", linespacing=1.44, zorder=4)

    # Step 4
    y4, h4 = 1.12, 1.16
    draw_card(ax, bx, y4, bw, h4, fc=C["amber_bg"], ec=C["amber"], lw=1.4, r=0.12, zorder=3, shadow=True)
    draw_header_badge(ax, bx + 0.14, y4 + h4 - 0.30, 0.62, 0.21, "Step 4", C["amber"], fontsize=7.2)
    ax.text(bx + 0.86, y4 + h4 - 0.195, "Installation Arbitration & Transition",
            fontsize=8.7, fontweight="bold", color="#7C2D12", va="center", ha="left", zorder=4)
    ax.text(bx + 0.16, y4 + 0.46,
            "• Re-rank feasible candidates with elapsed search time; gain $> \\max(5\\,\\mathrm{ms}, 2\\%)$\n"
            "• Retain: release buffered requests  |  Replace: drain queues, exports & receipts,\n"
            "  execute modeled handover (control orders, history transfer, routing ACKs)",
            fontsize=7.05, color="#5C2D0C", va="center", ha="left", linespacing=1.40, zorder=4)

    # Vertical arrows 1 -> 2 -> 3 -> 4
    mid_l = bx + bw / 2
    draw_arrow(ax, (mid_l, y1), (mid_l, y2 + h2), color=C["blue"], lw=1.4)
    draw_arrow(ax, (mid_l, y2), (mid_l, y3 + h3), color=C["blue"], lw=1.4)
    ax.text(mid_l + 0.12, (y2 + y3 + h3) / 2, "Change justified",
            fontsize=7.0, color=C["navy"], va="center", ha="left", fontweight="bold")
    draw_arrow(ax, (mid_l, y3), (mid_l, y4 + h4), color=C["navy"], lw=1.4)
    ax.text(mid_l + 0.12, (y3 + y4 + h4) / 2, "Evaluated candidates",
            fontsize=7.0, color=C["slate_mid"], va="center", ha="left")

    # Early-exit Retain bypass arrow on left gutter
    bypass_x = 0.54
    draw_polyline_arrow(
        ax,
        [(bx, y2 + h2 * 0.5), (bypass_x, y2 + h2 * 0.5),
         (bypass_x, y4 + h4 * 0.5), (bx, y4 + h4 * 0.5)],
        color=C["slate_mid"], lw=1.25, ls="--", ms=10, zorder=4
    )
    ax.text(bypass_x, (y2 + y4 + h4) / 2 + 0.12, "Omit search\n(retain)",
            fontsize=6.8, color=C["slate_mid"], va="center", ha="center", rotation=90,
            bbox=dict(boxstyle="round,pad=0.14", fc=C["slate_bg"], ec="none"), zorder=5)

    # -------------------------------------------------------------------------
    # RIGHT SIDE: 3 BLOCKCHAIN TIERS + IoT SITE LAYER
    # -------------------------------------------------------------------------
    tx = 7.30
    tw = 5.08

    # Tier 3: Global Chain
    yg, hg = 5.88, 1.06
    draw_card(ax, tx, yg, tw, hg, fc=C["navy_bg"], ec=C["navy"], lw=1.4, r=0.12, zorder=3, shadow=True)
    draw_header_badge(ax, tx + 0.14, yg + hg - 0.30, 1.24, 0.21, "Global Chain", C["navy"], fontsize=7.3)
    ax.text(tx + 1.48, yg + hg - 0.195, "1 chain  |  $f \\geq 2$,  $n \\in \\{7, 10\\}$,  $q = 2f + 1$",
            fontsize=7.6, color=C["navy"], va="center", ha="left", zorder=4)
    ax.text(tx + 0.16, yg + 0.39,
            "Orders regional commitments; updates global key-lifecycle ledger\n"
            "Global visibility attained here (superseded & revoked bindings rejected)",
            fontsize=7.15, color=C["slate_dark"], va="center", ha="left", linespacing=1.42, zorder=4)

    # Tier 2: Regional Chains
    yr, hr = 4.24, 1.08
    draw_card(ax, tx, yr, tw, hr, fc=C["teal_bg"], ec=C["teal"], lw=1.35, r=0.12, zorder=3, shadow=True)
    draw_header_badge(ax, tx + 0.14, yr + hr - 0.30, 1.44, 0.21, "Regional Chains", C["teal"], fontsize=7.3)
    ax.text(tx + 1.68, yr + hr - 0.195, "$R \\in \\{1, 2, 4\\}$ ($R \\leq S$),  hubs $h$,  leaders $l$",
            fontsize=7.6, color=C["teal"], va="center", ha="left", zorder=4)
    sub_y = yr + 0.12
    sub_h = 0.55
    sub_w = 1.52
    for idx, lbl in enumerate([
        "Regional Chain 1\n(Hub $h$, $n_c$, $l_c$)",
        "Regional Chain 2\n(Hub $h$, $n_c$, $l_c$)",
        "···  Regional Chain $R$\nOrders local checkpoints"
    ]):
        sx = tx + 0.14 + idx * 1.64
        draw_card(ax, sx, sub_y, sub_w, sub_h, fc=C["white"], ec="#7FB5B0", lw=0.95, r=0.07, zorder=4)
        ax.text(sx + sub_w / 2, sub_y + sub_h / 2, lbl,
                fontsize=6.55, color=C["slate_dark"], ha="center", va="center", linespacing=1.32, zorder=5)

    # Tier 1: Local Chains (Shards)
    yl, hl = 2.60, 1.08
    draw_card(ax, tx, yl, tw, hl, fc=C["blue_bg"], ec=C["blue"], lw=1.35, r=0.12, zorder=3, shadow=True)
    draw_header_badge(ax, tx + 0.14, yl + hl - 0.30, 1.54, 0.21, "Local Chains (Shards)", C["blue"], fontsize=7.2)
    ax.text(tx + 1.78, yl + hl - 0.195, "$S \\in \\{2, 4, 8\\}$,  $f \\geq 1$,  $n \\in \\{4, 7, 10\\}$",
            fontsize=7.6, color=C["blue"], va="center", ha="left", zorder=4)
    sub_yl = yl + 0.12
    for idx, lbl in enumerate([
        "Local Shard 1\n(BFT committee)",
        "Local Shard 2\n(BFT committee)",
        "···  Local Shard $S$\nOrders key records"
    ]):
        sx = tx + 0.14 + idx * 1.64
        draw_card(ax, sx, sub_yl, sub_w, sub_h, fc=C["white"], ec="#7BA7CE", lw=0.95, r=0.07, zorder=4)
        ax.text(sx + sub_w / 2, sub_yl + sub_h / 2, lbl,
                fontsize=6.55, color=C["slate_dark"], ha="center", va="center", linespacing=1.32, zorder=5)

    # Bottom Layer: IoT Administrative Sites
    ys, hs = 1.12, 0.98
    draw_card(ax, tx, ys, tw, hs, fc=C["white"], ec=C["slate_mid"], lw=1.25, r=0.12, zorder=3, shadow=True)
    draw_header_badge(ax, tx + 0.14, ys + hs - 0.30, 1.68, 0.21, "IoT Administrative Sites", C["slate_mid"], fontsize=7.1)
    ax.text(tx + 1.92, ys + hs - 0.195, "8 or 16 sites  |  ECDSA P-256 / SHA-256",
            fontsize=7.5, fontweight="bold", color=C["slate_dark"], va="center", ha="left", zorder=4)
    ax.text(tx + 0.16, ys + 0.35,
            "Owner-signed updates: Registration · Versioned rotation · Terminal revocation\n"
            "Private keys stay local; ordered streams (buffered during selection & handover)",
            fontsize=6.95, color=C["slate_mid"], va="center", ha="left", linespacing=1.40, zorder=4)

    # -------------------------------------------------------------------------
    # INTER-TIER ARROWS (Aligned upward column & downward ACK column)
    # -------------------------------------------------------------------------
    x_up = tx + tw * 0.35
    x_dn = tx + tw * 0.68

    # Sites -> Local Shards
    draw_arrow(ax, (x_up, ys + hs), (x_up, yl), color=C["navy"], lw=1.45)
    ax.text(x_up + 0.14, (ys + hs + yl) / 2, "Signed public-key records  (site-to-shard $a$)",
            fontsize=7.05, color=C["navy"], va="center", ha="left")

    # Local <-> Regional
    draw_arrow(ax, (x_up, yl + hl), (x_up, yr), color=C["navy"], lw=1.45)
    ax.text(x_up - 0.12, (yl + hl + yr) / 2, "Local checkpoints\n(shard-to-region $b$)",
            fontsize=6.95, color=C["navy"], va="center", ha="right", linespacing=1.22)
    draw_arrow(ax, (x_dn, yr), (x_dn, yl + hl), color=C["slate_mid"], lw=1.2, ls="--")
    ax.text(x_dn + 0.12, (yl + hl + yr) / 2, "Receipt ACKs",
            fontsize=6.95, color=C["slate_mid"], va="center", ha="left")

    # Regional <-> Global
    draw_arrow(ax, (x_up, yr + hr), (x_up, yg), color=C["navy"], lw=1.45)
    ax.text(x_up - 0.12, (yr + hr + yg) / 2, "Regional commitments",
            fontsize=6.95, color=C["navy"], va="center", ha="right")
    draw_arrow(ax, (x_dn, yg), (x_dn, yr + hr), color=C["slate_mid"], lw=1.2, ls="--")
    ax.text(x_dn + 0.12, (yr + hr + yg) / 2, "Receipt ACKs",
            fontsize=6.95, color=C["slate_mid"], va="center", ha="left")

    # -------------------------------------------------------------------------
    # CROSS-SYSTEM ARROWS (Symmetrical outer-border telemetry + control bus)
    # -------------------------------------------------------------------------
    top_y = 8.22
    left_top_x = lx + lw_c * 0.50
    right_top_x = rx + rw_c * 0.50
    draw_polyline_arrow(
        ax,
        [(right_top_x, ry + rh_c), (right_top_x, top_y),
         (left_top_x, top_y), (left_top_x, ly + lh_c)],
        color=C["slate_mid"], lw=1.45, ls="--", ms=12, zorder=5
    )
    ax.text(
        (left_top_x + right_top_x) / 2, top_y + 0.12,
        "Public telemetry snapshot $z_e$, observable queues, in-flight checkpoints & release timers",
        fontsize=8.0, fontweight="bold", color=C["slate_dark"], ha="center", va="bottom",
        bbox=dict(boxstyle="round,pad=0.16", fc=C["white"], ec="none"), zorder=6
    )

    # Control / installation bus: Step 4 -> Local, Regional, Global tiers
    bus_x = 6.56
    ax.plot([bx + bw, bus_x], [y4 + h4 * 0.5, y4 + h4 * 0.5],
            color=C["amber_line"], lw=1.65, solid_capstyle="round", zorder=5)
    ax.plot([bus_x, bus_x], [y4 + h4 * 0.5, yg + hg * 0.5],
            color=C["amber_line"], lw=1.65, solid_capstyle="round", zorder=5)
    for y_target in [yl + hl * 0.5, yr + hr * 0.5, yg + hg * 0.5]:
        draw_arrow(ax, (bus_x, y_target), (tx, y_target), color=C["amber_line"], lw=1.65, ms=12, zorder=5)

    ax.text(
        bus_x - 0.25, 4.78,
        "Architecture installation & handover\n$(S, R, a, b, h, n, l)$",
        fontsize=7.5, fontweight="bold", color=C["amber"],
        ha="center", va="center", rotation=90, linespacing=1.25,
        bbox=dict(boxstyle="round,pad=0.16", fc=C["white"], ec="none"), zorder=6
    )

    # -------------------------------------------------------------------------
    # RIGHTMOST MEASUREMENT SPAN: GLOBAL VISIBILITY DELAY
    # -------------------------------------------------------------------------
    br_x = 12.96
    y_bot = ys + hs * 0.5
    y_top = yg + hg * 0.5
    ax.plot([br_x - 0.14, br_x + 0.08], [y_bot, y_bot], color=C["indigo"], lw=1.35, zorder=5)
    ax.plot([br_x - 0.14, br_x + 0.08], [y_top, y_top], color=C["indigo"], lw=1.35, zorder=5)
    draw_arrow(ax, (br_x, y_bot + 0.04), (br_x, y_top - 0.04), color=C["indigo"], lw=1.5, ms=11, zorder=5)

    ax.text(
        br_x + 0.44, (y_bot + y_top) / 2,
        "Global visibility delay $L_G$\n(record issue to global commitment;\nincludes app processing, selection,\nqueue drainage & handover)",
        fontsize=7.45, fontweight="bold", color=C["indigo"],
        ha="center", va="center", rotation=90, linespacing=1.32, zorder=5
    )

    # -------------------------------------------------------------------------
    # LEGEND FOOTER BAR
    # -------------------------------------------------------------------------
    leg_y = 0.37
    draw_card(ax, 0.30, 0.14, 13.40, 0.46, fc=C["slate_bg"], ec=C["slate_light"], lw=0.9, r=0.10, zorder=2)
    items = [
        (0.62,  C["navy"],       "-",  "Key-record & checkpoint flow"),
        (3.85,  C["slate_mid"],  "--", "ACK receipts, telemetry & early-retain bypass"),
        (8.42,  C["amber_line"], "-",  "Reconfiguration & installation control"),
        (11.82, C["indigo"],     "-",  "Measured delay"),
    ]
    for ix, col, ls_i, label in items:
        draw_arrow(ax, (ix, leg_y), (ix + 0.46, leg_y), color=col, lw=1.5, ls=ls_i, ms=9, zorder=4)
        ax.text(ix + 0.54, leg_y, label, fontsize=7.45, color=C["slate_dark"], va="center", ha="left", zorder=4)

    plt.subplots_adjust(left=0.004, right=0.996, top=0.994, bottom=0.006)
    os.makedirs(out_dir, exist_ok=True)
    for ext in ["svg", "pdf", "png"]:
        fig.savefig(os.path.join(out_dir, f"Fig1_adaptive_architecture.{ext}"),
                    dpi=300 if ext == "png" else None, facecolor=C["white"])
    plt.close(fig)
    print("Saved Fig 1")


# =============================================================================
# FIGURE 2: Adaptive Babirusa search and sequential Family cooperation
# =============================================================================
def build_fig2(out_dir):
    fig, ax = plt.subplots(figsize=(11.6, 7.6), dpi=300)
    ax.set_xlim(0, 14.4)
    ax.set_ylim(0, 9.4)
    ax.axis("off")
    fig.patch.set_facecolor(C["white"])

    # Panel headers (Springer Nature lowercase bold a / b style matching Figs. 5-9)
    ax.text(0.30, 9.16, "a", fontsize=12.0, fontweight="bold", color=C["slate_dark"], va="top", ha="left")
    ax.text(0.56, 9.14, "Bounded multi-family search & adaptive action selection",
            fontsize=10.2, fontweight="bold", color=C["navy"], va="top", ha="left")

    ax.text(7.24, 9.16, "b", fontsize=12.0, fontweight="bold", color=C["slate_dark"], va="top", ha="left")
    ax.text(7.52, 9.14, "Sequential Family cooperation (Algorithm 2) & controls",
            fontsize=10.2, fontweight="bold", color=C["navy"], va="top", ha="left")

    # Panel outer containers
    draw_card(ax, 0.30, 0.24, 6.46, 8.62, fc=C["slate_bg"], ec=C["border"], lw=1.1, r=0.18, zorder=1)
    draw_card(ax, 7.24, 0.24, 6.86, 8.62, fc=C["slate_bg"], ec=C["border"], lw=1.1, r=0.18, zorder=1)

    # =========================================================================
    # PANEL (a): BOUNDED MULTI-FAMILY SEARCH
    # =========================================================================
    ax_x = 0.78
    ax_w = 5.74

    # 1. Search-Family State Pool
    pf_y, pf_h = 6.32, 2.28
    draw_card(ax, ax_x, pf_y, ax_w, pf_h, fc=C["white"], ec=C["navy"], lw=1.35, r=0.12, zorder=2, shadow=True)
    ax.text(ax_x + 0.16, pf_y + pf_h - 0.18, "Search-Family State Pool",
            fontsize=8.8, fontweight="bold", color=C["navy"], va="top", ha="left", zorder=4)
    draw_header_badge(ax, ax_x + 2.74, pf_y + pf_h - 0.36, 2.84, 0.26,
                      "Quota:  $5N_{\\mathrm{aux}}(t) \\leq N_{\\mathrm{all}}(t)$  ($\\leq 20\\%$)",
                      C["navy"], fontsize=6.85)

    # Three family cards inside pool
    fc_y = pf_y + 0.16
    fc_h = 1.62
    # Main family
    draw_card(ax, ax_x + 0.14, fc_y, 1.98, fc_h, fc=C["navy_bg"], ec=C["navy"], lw=1.2, r=0.09, zorder=3)
    ax.text(ax_x + 1.13, fc_y + fc_h - 0.16, "Main Family",
            fontsize=8.0, fontweight="bold", color=C["navy"], ha="center", va="top", zorder=4)
    ax.text(ax_x + 0.24, fc_y + 0.68,
            "• Center tracks global\n  incumbent $x^*$\n"
            "• Cycles topology, sizing\n  & leader groups\n"
            "• 3-entry feasible archive\n"
            "• 3 of 4 ordinary steps",
            fontsize=6.55, color=C["slate_dark"], va="center", ha="left", linespacing=1.30, zorder=4)

    # Aux family 1
    draw_card(ax, ax_x + 2.24, fc_y, 1.62, fc_h, fc=C["teal_bg"], ec=C["teal"], lw=1.15, r=0.09, zorder=3)
    ax.text(ax_x + 3.05, fc_y + fc_h - 0.16, "Auxiliary Family 1",
            fontsize=7.65, fontweight="bold", color=C["teal"], ha="center", va="top", zorder=4)
    ax.text(ax_x + 2.34, fc_y + 0.68,
            "• Distinct topology via\n  Swimming after 18\n  non-improving evals\n"
            "• 4-eval trial; retire\n  after 12 stalled evals\n"
            "• 3-entry donor archive",
            fontsize=6.4, color=C["slate_dark"], va="center", ha="left", linespacing=1.30, zorder=4)

    # Aux family 2
    draw_card(ax, ax_x + 3.98, fc_y, 1.62, fc_h, fc=C["teal_bg"], ec=C["teal"], lw=1.1, r=0.09, ls="--", zorder=3)
    ax.text(ax_x + 4.79, fc_y + fc_h - 0.16, "Auxiliary Family 2",
            fontsize=7.65, fontweight="bold", color=C["teal"], ha="center", va="top", zorder=4)
    ax.text(ax_x + 4.08, fc_y + 0.68,
            "• At most 2 auxiliary\n  slots (1 attempt each)\n"
            "• Considered on every\n  4th ordinary step\n"
            "• Archive kept as donor\n  after deactivation",
            fontsize=6.4, color=C["slate_dark"], va="center", ha="left", linespacing=1.30, zorder=4)

    # 2. Adaptive Operator Scheduler
    sc_y, sc_h = 4.62, 1.32
    draw_card(ax, ax_x, sc_y, ax_w, sc_h, fc=C["white"], ec=C["blue"], lw=1.25, r=0.12, zorder=2, shadow=True)
    ax.text(ax_x + 0.16, sc_y + sc_h - 0.16, "Adaptive Operator Selection  (Window: last 8 completed actions)",
            fontsize=8.3, fontweight="bold", color=C["blue"], va="top", ha="left", zorder=4)
    ax.text(ax_x + 0.16, sc_y + 0.52,
            "• Efficiency score:  $u(o) = \\sqrt{q_E(o)\\,q_C(o)}$  (normalized gain / eval & gain / CPU ms)\n"
            "• Relative score:  $s_o = u(o) / (u(o) + u_{\\mathrm{local}})$;  first 9 steps use Mud ploughing\n"
            "• Forced exploration after 24 evals without exploration (alternating Scouting / Swimming)",
            fontsize=6.95, color=C["slate_dark"], va="center", ha="left", linespacing=1.42, zorder=4)

    # Arrow Pool -> Scheduler
    mid_a = ax_x + ax_w / 2
    draw_arrow(ax, (mid_a, pf_y), (mid_a, sc_y + sc_h), color=C["navy"], lw=1.4)
    ax.text(mid_a + 0.12, (pf_y + sc_y + sc_h) / 2, "Select family & variable group",
            fontsize=6.9, color=C["slate_mid"], va="center", ha="left")

    # 3. Four Search Actions (2x2 Grid)
    act_w = 2.78
    act_h = 1.18
    row1_y = 3.04
    row2_y = 1.70
    col1_x = ax_x
    col2_x = ax_x + act_w + 0.18

    # Mud ploughing
    draw_card(ax, col1_x, row1_y, act_w, act_h, fc=C["blue_bg"], ec=C["blue"], lw=1.3, r=0.10, zorder=3, shadow=True)
    draw_header_badge(ax, col1_x + 0.11, row1_y + act_h - 0.28, 1.32, 0.20, "Mud ploughing", C["blue"], fontsize=7.0)
    ax.text(col1_x + act_w - 0.11, row1_y + act_h - 0.18, "prob. ≥ 0.82",
            fontsize=6.8, fontweight="bold", color=C["blue"], ha="right", va="center", zorder=4)
    ax.text(col1_x + 0.12, row1_y + 0.44,
            "Guided categorical refinement:\npath-ordered moves, coupled changes,\nload-weighted split & merge",
            fontsize=6.7, color=C["slate_dark"], va="center", ha="left", linespacing=1.34, zorder=4)

    # Family cooperation (highlighted in amber — links to Panel b)
    draw_card(ax, col2_x, row1_y, act_w, act_h, fc=C["amber_bg"], ec=C["amber"], lw=1.55, r=0.10, zorder=3, shadow=True)
    draw_header_badge(ax, col2_x + 0.11, row1_y + act_h - 0.28, 1.46, 0.20, "Family cooperation", C["amber"], fontsize=6.9)
    ax.text(col2_x + act_w - 0.11, row1_y + act_h - 0.18, "$0.01 + 0.09\\,s_o$",
            fontsize=6.8, fontweight="bold", color=C["amber"], ha="right", va="center", zorder=4)
    ax.text(col2_x + 0.12, row1_y + 0.44,
            "Local step + transfer complete chain\ntuple $(h_c, n_c, l_c)$ from another\nfamily's archive  (detail in b)",
            fontsize=6.7, color="#5C2D0C", va="center", ha="left", linespacing=1.34, zorder=4)

    # Solitary scouting
    draw_card(ax, col1_x, row2_y, act_w, act_h, fc=C["teal_bg"], ec=C["teal"], lw=1.25, r=0.10, zorder=3, shadow=True)
    draw_header_badge(ax, col1_x + 0.11, row2_y + act_h - 0.28, 1.40, 0.20, "Solitary scouting", C["teal"], fontsize=6.95)
    ax.text(col1_x + act_w - 0.11, row2_y + act_h - 0.18, "$0.01 + 0.03\\,s_o$",
            fontsize=6.8, fontweight="bold", color=C["teal"], ha="right", va="center", zorder=4)
    ax.text(col1_x + 0.12, row2_y + 0.44,
            "Independently sample complete\ndecision vector; apply 1 guided\nlocal-refinement step if feasible",
            fontsize=6.7, color=C["slate_dark"], va="center", ha="left", linespacing=1.34, zorder=4)

    # Swimming
    draw_card(ax, col2_x, row2_y, act_w, act_h, fc=C["indigo_bg"], ec=C["indigo"], lw=1.25, r=0.10, zorder=3, shadow=True)
    draw_header_badge(ax, col2_x + 0.11, row2_y + act_h - 0.28, 1.04, 0.20, "Swimming", C["indigo"], fontsize=7.0)
    ax.text(col2_x + act_w - 0.11, row2_y + act_h - 0.18, "$0.01 + 0.03\\,s_o$",
            fontsize=6.8, fontweight="bold", color=C["indigo"], ha="right", va="center", zorder=4)
    ax.text(col2_x + 0.12, row2_y + 0.44,
            "Partial restart: resample 1 variable\ngroup + refine if feasible; also seeds\nnew auxiliary families",
            fontsize=6.7, color=C["slate_dark"], va="center", ha="left", linespacing=1.34, zorder=4)

    # Branched arrows from Scheduler -> Action grid
    bus_a_y = 4.41
    ax.plot([mid_a, mid_a], [sc_y, bus_a_y], color=C["blue"], lw=1.35, zorder=4)
    ax.plot([col1_x + act_w * 0.5, col2_x + act_w * 0.5], [bus_a_y, bus_a_y], color=C["blue"], lw=1.35, zorder=4)
    draw_arrow(ax, (col1_x + act_w * 0.5, bus_a_y), (col1_x + act_w * 0.5, row1_y + act_h), color=C["blue"], lw=1.35, ms=9.5)
    draw_arrow(ax, (col2_x + act_w * 0.5, bus_a_y), (col2_x + act_w * 0.5, row1_y + act_h), color=C["amber"], lw=1.35, ms=9.5)

    # Subtle vertical connectors down to row 2 from scheduler center channel
    mid_gap = col1_x + act_w + 0.09
    ax.plot([mid_gap, mid_gap], [bus_a_y, row2_y + act_h + 0.08], color=C["slate_mid"], lw=1.1, ls=":", zorder=2)
    ax.plot([col1_x + act_w * 0.72, col2_x + act_w * 0.28],
            [row2_y + act_h + 0.08, row2_y + act_h + 0.08], color=C["slate_mid"], lw=1.1, ls=":", zorder=2)
    draw_arrow(ax, (col1_x + act_w * 0.72, row2_y + act_h + 0.08),
               (col1_x + act_w * 0.72, row2_y + act_h), color=C["teal"], lw=1.15, ms=8)
    draw_arrow(ax, (col2_x + act_w * 0.28, row2_y + act_h + 0.08),
               (col2_x + act_w * 0.28, row2_y + act_h), color=C["indigo"], lw=1.15, ms=8)

    # 4. Common Evaluator, Accounting & Stopping Check
    ev_y, ev_h = 0.44, 0.94
    draw_card(ax, ax_x, ev_y, ax_w, ev_h, fc=C["white"], ec=C["slate_dark"], lw=1.25, r=0.12, zorder=3, shadow=True)
    ax.text(ax_x + 0.16, ev_y + ev_h - 0.15, "Common Decoder, Repair, Evaluation & Stopping Check",
            fontsize=8.1, fontweight="bold", color=C["slate_dark"], va="top", ha="left", zorder=4)
    ax.text(ax_x + 0.16, ev_y + 0.36,
            "• Every submitted candidate counts (incl. repeats & infeasibles); screening CPU charged\n"
            "• Update centers, archives & incumbent on strict improvement; check eval / CPU limit",
            fontsize=6.85, color=C["slate_mid"], va="center", ha="left", linespacing=1.40, zorder=4)

    # Arrows from action grid -> evaluator
    draw_arrow(ax, (col1_x + act_w * 0.5, row2_y), (col1_x + act_w * 0.5, ev_y + ev_h), color=C["slate_dark"], lw=1.25, ms=9.5)
    draw_arrow(ax, (col2_x + act_w * 0.5, row2_y), (col2_x + act_w * 0.5, ev_y + ev_h), color=C["slate_dark"], lw=1.25, ms=9.5)

    # Return loop on left gutter back to Search-Family Pool
    ret_x = 0.54
    draw_polyline_arrow(
        ax,
        [(ax_x, ev_y + ev_h * 0.5), (ret_x, ev_y + ev_h * 0.5),
         (ret_x, pf_y + pf_h * 0.5), (ax_x, pf_y + pf_h * 0.5)],
        color=C["navy"], lw=1.3, ls="--", ms=10, zorder=4
    )
    ax.text(ret_x, 4.15, "Next iteration\n(budget remains)",
            fontsize=6.5, color=C["navy"], ha="center", va="center", rotation=90,
            bbox=dict(boxstyle="round,pad=0.12", fc=C["slate_bg"], ec="none"), zorder=5)

    # =========================================================================
    # PANEL (b): SEQUENTIAL FAMILY COOPERATION & CONTROLS
    # =========================================================================
    bx_x = 7.50
    bx_w = 6.34

    # Step 1: First Local Proposal & Recipient Selection
    s1_y, s1_h = 7.22, 1.38
    draw_card(ax, bx_x, s1_y, bx_w, s1_h, fc=C["white"], ec=C["blue"], lw=1.3, r=0.12, zorder=2, shadow=True)
    draw_header_badge(ax, bx_x + 0.14, s1_y + s1_h - 0.30, 0.62, 0.21, "Step 1", C["blue"], fontsize=7.1)
    ax.text(bx_x + 0.86, s1_y + s1_h - 0.195, "Evaluate First Local Proposal & Select Recipient  (Eq. 10)",
            fontsize=8.3, fontweight="bold", color=C["slate_dark"], va="center", ha="left", zorder=4)

    # Mini flow inside Step 1
    mf_y, mf_h = s1_y + 0.16, 0.74
    draw_card(ax, bx_x + 0.16, mf_y, 1.32, mf_h, fc=C["slate_bg"], ec=C["border"], lw=1.0, r=0.08, zorder=3)
    ax.text(bx_x + 0.82, mf_y + mf_h / 2, "Family center\n$x$", fontsize=7.2, fontweight="bold",
            color=C["slate_dark"], ha="center", va="center", linespacing=1.25, zorder=4)

    draw_arrow(ax, (bx_x + 1.48, mf_y + mf_h / 2), (bx_x + 2.34, mf_y + mf_h / 2), color=C["blue"], lw=1.35, ms=9)
    ax.text(bx_x + 1.91, mf_y + mf_h / 2 + 0.24, "Mud ploughing\n(1st eval)",
            fontsize=6.35, color=C["blue"], ha="center", va="center", linespacing=1.16, zorder=4)

    draw_card(ax, bx_x + 2.34, mf_y, 1.38, mf_h, fc=C["blue_bg"], ec=C["blue"], lw=1.1, r=0.08, zorder=3)
    ax.text(bx_x + 3.03, mf_y + mf_h / 2, "Local proposal\n$y$  (obj. $L$)", fontsize=7.1, fontweight="bold",
            color=C["navy"], ha="center", va="center", linespacing=1.25, zorder=4)

    draw_arrow(ax, (bx_x + 3.72, mf_y + mf_h / 2), (bx_x + 4.30, mf_y + mf_h / 2), color=C["blue"], lw=1.35, ms=9)

    draw_card(ax, bx_x + 4.30, mf_y, 1.88, mf_h, fc=C["amber_bg"], ec=C["amber"], lw=1.2, r=0.08, zorder=3)
    ax.text(bx_x + 5.24, mf_y + mf_h / 2,
            "Recipient $r$\n$y$ if $F_{\\mathrm{eff}}(y) < F_{\\mathrm{eff}}(x)$;\nelse $x$ (ties retain $x$)",
            fontsize=6.65, color="#5C2D0C", ha="center", va="center", linespacing=1.22, zorder=4)

    # Step 2: Coupled Chain-Tuple Transfer & Structural Admission Gate
    s2_y, s2_h = 4.46, 2.38
    draw_card(ax, bx_x, s2_y, bx_w, s2_h, fc=C["white"], ec=C["amber"], lw=1.45, r=0.12, zorder=2, shadow=True)
    draw_header_badge(ax, bx_x + 0.14, s2_y + s2_h - 0.30, 0.62, 0.21, "Step 2", C["amber"], fontsize=7.1)
    ax.text(bx_x + 0.86, s2_y + s2_h - 0.195, "Coupled Chain-Tuple Transfer $C_c(r, d)$ & Admission  (Eq. 9)",
            fontsize=8.25, fontweight="bold", color="#7C2D12", va="center", ha="left", zorder=4)

    ax.text(bx_x + 0.16, s2_y + s2_h - 0.48,
            "Rank donors $d$ from other families' feasible archives (objective → group distance → family → eval index)",
            fontsize=6.75, color=C["slate_mid"], va="center", ha="left", zorder=4)

    # Visual transfer schematic: Donor d -> Recipient Candidate z
    tr_y, tr_h = s2_y + 0.66, 1.06
    # Left card: Donor d
    draw_card(ax, bx_x + 0.16, tr_y, 2.38, tr_h, fc=C["slate_bg"], ec=C["border"], lw=1.0, r=0.08, zorder=3)
    ax.text(bx_x + 1.35, tr_y + tr_h - 0.13, "Donor architecture $d$",
            fontsize=7.3, fontweight="bold", color=C["slate_dark"], ha="center", va="top", zorder=4)
    # Highlighted chain c block in donor
    draw_card(ax, bx_x + 0.26, tr_y + 0.12, 2.18, 0.66, fc=C["amber_bg"], ec=C["amber"], lw=1.2, r=0.06, zorder=4)
    ax.text(bx_x + 1.35, tr_y + 0.45,
            "Chain $c$ tuple:  $z_c(d) = (h_c, n_c, l_c)$\nHub $h_c$ → validator pool →\ncommittee size $n_c$ → leader $l_c$",
            fontsize=6.5, color="#5C2D0C", ha="center", va="center", linespacing=1.24, zorder=5)

    # Transfer arrow aligned directly with the Chain c tuple row
    draw_arrow(ax, (bx_x + 2.54, tr_y + 0.60), (bx_x + 3.50, tr_y + 0.60), color=C["amber_line"], lw=1.7, ms=11, zorder=5)
    ax.text(bx_x + 3.02, tr_y + 0.87, "Copy tuple\ntogether", fontsize=6.65, fontweight="bold",
            color=C["amber"], ha="center", va="center", linespacing=1.18, zorder=5)

    # Right card: Constructed candidate z
    draw_card(ax, bx_x + 3.50, tr_y, 2.68, tr_h, fc=C["slate_bg"], ec=C["navy"], lw=1.1, r=0.08, zorder=3)
    ax.text(bx_x + 4.84, tr_y + tr_h - 0.13, "Transferred candidate $z$",
            fontsize=7.3, fontweight="bold", color=C["navy"], ha="center", va="top", zorder=4)
    draw_card(ax, bx_x + 3.60, tr_y + 0.44, 2.48, 0.34, fc=C["amber_bg"], ec=C["amber"], lw=1.05, r=0.05, zorder=4)
    ax.text(bx_x + 4.84, tr_y + 0.61, "Chain $c$:  $(h_c, n_c, l_c)$ from donor $d$",
            fontsize=6.5, fontweight="bold", color="#7C2D12", ha="center", va="center", zorder=5)
    draw_card(ax, bx_x + 3.60, tr_y + 0.10, 2.48, 0.28, fc="#E2E8F0", ec="#94A3B8", lw=0.85, r=0.05, zorder=4)
    ax.text(bx_x + 4.84, tr_y + 0.24, "Unchanged from $r$:  $(S, R, a, b)$ & chains $k \\neq c$",
            fontsize=6.35, color=C["slate_dark"], ha="center", va="center", zorder=5)

    # Structural admission gate strip at bottom of Step 2
    draw_card(ax, bx_x + 0.16, s2_y + 0.12, bx_w - 0.32, 0.42, fc="#F1F5F9", ec=C["border"], lw=0.9, r=0.06, zorder=3)
    ax.text(bx_x + 0.28, s2_y + 0.33,
            "Admission screening (≤ 16 checks; no objective call, CPU time charged): exact tuple & unselected-chain\n"
            "preservation after canonical decoding, chain $c$ changes, distinct from $y$, previously unevaluated",
            fontsize=6.45, color=C["slate_dark"], va="center", ha="left", linespacing=1.28, zorder=4)

    # Arrow Step 1 -> Step 2
    mid_b = bx_x + bx_w / 2
    draw_arrow(ax, (mid_b, s1_y), (mid_b, s2_y + s2_h), color=C["amber_line"], lw=1.45)

    # Step 3: Second Evaluation, Fallback & Conditional Credit
    s3_y, s3_h = 2.38, 1.56
    draw_card(ax, bx_x, s3_y, bx_w, s3_h, fc=C["white"], ec=C["navy"], lw=1.35, r=0.12, zorder=2, shadow=True)
    draw_header_badge(ax, bx_x + 0.14, s3_y + s3_h - 0.30, 0.62, 0.21, "Step 3", C["navy"], fontsize=7.1)
    ax.text(bx_x + 0.86, s3_y + s3_h - 0.195, "Reevaluate Candidate, Update States & Assign Credit  (Eq. 11)",
            fontsize=8.2, fontweight="bold", color=C["navy"], va="center", ha="left", zorder=4)
    ax.text(bx_x + 0.16, s3_y + 0.64,
            "• Evaluate admitted transfer $z$ (or local fallback) in recipient hierarchy (2nd eval, obj. $D$)\n"
            "• Center update:  $x^+ \\in \\mathrm{argmin}_{v \\in \\{x, y, z\\} \\cap \\mathcal{F}}\\, F(v)$;  incumbent updated only on strict gain\n"
            "• Conditional 2nd-step credit:  $\\tilde{g}_2 = \\max\\{0, \\min(B, L) - D\\} / \\max(1, |B|)$\n"
            "• Both steps use full sequence eval count & CPU duration; interrupted sequences get no credit",
            fontsize=6.8, color=C["slate_dark"], va="center", ha="left", linespacing=1.42, zorder=4)

    # Dual arrows from Step 2 -> Step 3 (Admitted transfer vs Local fallback)
    x_adm = bx_x + bx_w * 0.28
    x_fb  = bx_x + bx_w * 0.72
    draw_arrow(ax, (x_adm, s2_y), (x_adm, s3_y + s3_h), color=C["navy"], lw=1.45)
    ax.text(x_adm - 0.10, (s2_y + s3_y + s3_h) / 2, "Admissible transfer\n(donor step)",
            fontsize=6.6, fontweight="bold", color=C["navy"], va="center", ha="right", linespacing=1.18)

    draw_arrow(ax, (x_fb, s2_y), (x_fb, s3_y + s3_h), color=C["slate_mid"], lw=1.25, ls="--")
    ax.text(x_fb + 0.10, (s2_y + s3_y + s3_h) / 2, "None admissible\n(2nd local step)",
            fontsize=6.6, color=C["slate_mid"], va="center", ha="left", linespacing=1.18)

    # 4. Matched Experimental Controls & Branch-Cooperation Extension Box
    ct_y, ct_h = 0.44, 1.66
    draw_card(ax, bx_x, ct_y, bx_w, ct_h, fc=C["indigo_bg"], ec=C["indigo"], lw=1.2, r=0.12, zorder=2)
    ax.text(bx_x + 0.16, ct_y + ct_h - 0.15, "Matched Attribution Controls & Branch-Cooperation Extension",
            fontsize=8.1, fontweight="bold", color=C["indigo"], va="top", ha="left", zorder=4)
    ax.text(bx_x + 0.16, ct_y + 0.68,
            "• Paired cooperation control (Sec. 4.2): evaluates local $y$ and donor $z$ from the same\n"
            "  unchanged center $x$ in randomized order; credits donor only beyond $\\min(B, L)$.\n"
            "• Two-step local control (Sec. 4.6): replaces Step 2 with a 2nd Mud ploughing move\n"
            "  under identical scheduling to test donor value beyond extra local refinement.\n"
            "• Branch-cooperation extension (Sec. 4.7): seeds aux family from preliminary topology;\n"
            "  schedules steps 10, 14, 18, ...; transfers whole branch $(h, n, l, \\mathrm{parent}, \\mathrm{sites})$ (≤ 8 + single).",
            fontsize=6.55, color=C["slate_dark"], va="center", ha="left", linespacing=1.34, zorder=4)

    # =========================================================================
    # CROSS-PANEL CONNECTOR: Panel (a) Family cooperation -> Panel (b) Step 1
    # =========================================================================
    gutter_x = 7.00
    draw_polyline_arrow(
        ax,
        [(col2_x + act_w, row1_y + act_h * 0.5),
         (gutter_x, row1_y + act_h * 0.5),
         (gutter_x, s1_y + s1_h * 0.5),
         (bx_x, s1_y + s1_h * 0.5)],
        color=C["amber_line"], lw=1.7, ms=11, zorder=6
    )

    plt.subplots_adjust(left=0.004, right=0.996, top=0.994, bottom=0.006)
    os.makedirs(out_dir, exist_ok=True)
    for ext in ["svg", "pdf", "png"]:
        fig.savefig(os.path.join(out_dir, f"Fig2_babirusa_search.{ext}"),
                    dpi=300 if ext == "png" else None, facecolor=C["white"])
    plt.close(fig)
    print("Saved Fig 2")


if __name__ == "__main__":
    out_dir = r"C:\abobft_hierarchical\manuscript\discover_ai_20261203_revision027\figures_vector"
    build_fig1(out_dir)
    build_fig2(out_dir)
