# Fix the data volume before measuring anything

The demo platform holds about 2 years of history (roughly 3M Orders, 300K Deposits, 10 Funds with daily Fund prices) plus about 20 new Orders a second during a Run, and these figures were chosen before any timing was taken. The Legacy pipeline's slowness depends heavily on volume, so tuning the volume after seeing results would let the before-and-after be bent either way; fixing it first keeps the comparison honest. Any later change to these figures needs a new ADR and fresh Recordings.
