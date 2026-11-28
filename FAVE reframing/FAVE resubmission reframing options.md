# FAVE resubmission: reframing options

Nov 28, 2026 · Parisa · Live doc: https://claude.ai/artifact/Q25pPQMF3YoNA2RjQ5DJMV

## Why reframe

TVCG rejected FAVE for limited visualization novelty. Since then we tested about ten candidate techniques against two tests: (1) it shows something no map or standard chart shows, and (2) the technique itself is not common.

| Candidate | Test 1 | Test 2 | Killed by |
| --- | --- | --- | --- |
| Inequality map (index-preserving merging) | partly | no | Segplot compression (Elbers & Gruijters) |
| Barrier / torn map | no | partly | Plain map ranked travel better (Spearman 0.977 vs 0.956) |
| Lever / beam of the concentration index | no | no | A concentration curve shows the same |
| Simpson ledger (Stockholm income gap) | yes | no | Three maps plus a stacked chart; comet charts (TVCG 2014) |
| Many equally fair plans | yes | no | Lombardi 2020, CounterCrime TVCG 2025, SmartAdP TVCG 2017 |
| Shortfall-keeping aggregation | partly | no | A headcount map hides no one; max-p regions |
| Reason Grid (multiverse + values) | yes | partly | Outcome matrix, Karnaugh map, Peng 2004; better as a separate paper |

The pattern: FAVE's data keeps producing strong findings, but each can be drawn with known charts. A search for new encodings of FAVE's current content is still running.

## Findings we can stand on

Four findings are checked on real data and were not found in the literature we searched. Each one says the usual summary of accessibility misleads.

| # | Finding | Evidence | Closest prior work |
| --- | --- | --- | --- |
| F1 | Averaged maps hide the worst-off | Residents beyond the walking target who live in areas drawn as fine: Stockholm grocery 55% (DeSO), 70% (RegSO), 37% (500 m hexagons); Malmö primary school 51% (DeSO), 91% (RegSO) | Melbourne study in J. Transport Geography (problem measured, abstract only); Martens et al. 2022 |
| F2 | The fairness index cannot see who gains | Malmö, 2 new pharmacies at 94 grocery sites: 55 plans reach almost the same index, but the poorest 40% get 0% to 23% of the gain. Minimising the index favours richer outskirts, because access already favours the poorer side (CI -0.045) | Jain et al. FAccT 2025 (theory, not spatial); IF-City shows one plan only |
| F3 | Where incomes grow can widen a gap that closes inside districts | Stockholm 2010-2023: city income gap Swedish- vs foreign-born +0.21 price base amounts; inside districts -0.05, uneven growth +0.43, people moving -0.17 | Kitagawa decomposition (method); comet charts TVCG 2014 |
| F4 | Building vs resident weighting changes the verdict | Same walk times, weight = residents^t: Stockholm pharmacy CI -0.017 (count buildings, favours poorer) flips to +0.047 (count residents, favours richer); Stockholm health centre +0.003 to +0.120. Malmö and Göteborg CI changes up to 40% and is not monotone in t | PySAL weighted Pen's Parade (static); Gluschenko 2018 (weighting debate in economics) |

Also fixed: FAVE read SCB code F as foreign-born, but F means primary-school education. All foreign-born fields are now re-baked (commit f145d98).

## Option A: Auditing what accessibility summaries hide (stay at TVCG)

**Claim.** FAVE is a visual analytics approach for auditing accessibility-equity summaries. Each view targets one documented pitfall: averaging (F1), index blindness (F2), composition and growth (F3), weighting (F4).

**Contribution type.** A pitfall framework drawn from the equity literature, views matched to each pitfall, evidence from three cities, and a study showing that people misread standard views without FAVE.

**Answers the reviewers.** "Limited novelty" becomes "new analytic framing plus evidence that the standard views mislead", not a new chart.

**Risks.**

- Close to the design-study and empirical-study framings set aside earlier; a reviewer may still say "no new technique".
- Needs a real user study (planners or researchers, standard views vs FAVE).

## Option B: Split into two papers

**Claim.**

- Paper 1 (VIS/TVCG): the Reason Grid prototype. Two people's values become model settings; the tool shows what is certain for each, the smallest concession, and the council agenda. FAVE is the case study.
- Paper 2 (domain journal, e.g. CEUS, Environment and Planning B, J. Transport Geography): FAVE as the method, with findings F1 to F3 across three cities.

**Answers the reviewers.** The novelty claim moves to the part that survived prior-art checks: the two-person belief reasoning (no prior work found for smallest concession, hitting-set agenda, or value clashes no vote can settle).

**Risks.**

- The Reason Grid's grid itself is known (outcome matrix, Karnaugh map, Peng 2004, Jin 2008); it must beat those orderings and needs a study with real stakeholders.
- Two papers to write; Paper 2 means a venue change, which was set aside earlier.
- Reviewers may call the reasoning part decision support, not visualization.

## Option C: Findings-led paper

**Claim.** "What accessibility-equity summaries hide: evidence from three Swedish cities." The contribution is the four findings and a checklist for planners; FAVE is the instrument that produced them.

**Answers the reviewers.** It no longer claims visualization novelty, so that complaint no longer applies.

**Risks.**

- It leaves the visualization community; a venue change was set aside earlier.
- F1 overlaps the Melbourne study (the problem is already measured there); F2 and F3 carry the novelty.
- Lowest risk of rejection, but the smallest gain for a visualization PhD.

## Recommendation and questions

Recommendation: Option A, keeping Option B's Reason Grid as a separate follow-up paper. A stays at TVCG and answers the review directly. The findings give it evidence instead of features.

Questions for the supervisor:

1. Can a TVCG paper rest on an analytic framing plus evaluation, without a new technique?
2. Is a user study with planners realistic before the resubmission deadline?
3. Should the Reason Grid be its own paper, or wait?
4. Is a domain journal (Option C) acceptable as a fallback?

## New ways to draw FAVE's current content (checked 28 Nov)

| Idea | Verdict | Closest prior work | Main reviewer objection |
| --- | --- | --- | --- |
| Weighting morph: buildings grow from 1 to their residents while the curve and CI update live | Partly new, clearest gap; backed by the Stockholm flip (F4) | Comet charts TVCG 2014; value-by-alpha maps 2010; cartogram animation (Duncan et al. TVCG 2021) | A half-weighted index has no meaning, so it is an animated toggle |
| Rank-geo map: one axis is income rank, the other keeps geography | Partly new | van Beusekom et al. GIScience 2023; Deimos CHI 2023; Tilt Map TVCG 2021 | A linked map plus curve does the same |
| Concentration curve as a ribbon on the map | New as an encoding, weak | Rauscher et al. EuroVis 2025; Necklace Maps TVCG 2010 | The ribbon zig-zags; its shape carries no meaning |
| Resident race (animated dots to the nearest service) | Partly new | Helsinki mode race (press); Yau 2015; deck.gl TripsLayer | Animation is worse than static for analysis (Robertson et al. TVCG 2008) |
| Crowding swarm (dots queue at shared services) | New, but misleading | Queue animation tools; agent models | E2SFCA is not a queue |

Not accessible: Ware 1998 thesis, SandDance PDF, Zhang et al. 2018 PDF, Cromley 2019, FlowingData (Yau), Griffin et al. 2006, Robertson et al. 2008 full text.
