name: TEST LONG AUTO SCAN

on:
  workflow_dispatch:
  schedule:
    - cron: "5 * * * *"

permissions:
  contents: write

concurrency:
  group: test-long-scan
  cancel-in-progress: false

jobs:
  scan:
    runs-on: ubuntu-latest
    timeout-minutes: 20

    steps:
      - name: Checkout
        uses: actions/checkout@v4
        with:
          ref: main
          fetch-depth: 0

      - name: Set up Python
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"

      - name: Install requirements
        run: |
          python -m pip install --upgrade pip
          pip install -r requirements.txt

      - name: Show scanner version
        run: |
          grep -m1 '^VERSION' test_long_scanner.py || echo "VERSION line not found"

      - name: Check Telegram Secrets
        env:
          TELEGRAM_BOT_TOKEN: ${{ secrets.TELEGRAM_BOT_TOKEN }}
          TELEGRAM_CHAT_ID: ${{ secrets.TELEGRAM_CHAT_ID }}
        run: |
          if [ -n "$TELEGRAM_BOT_TOKEN" ]; then echo "TELEGRAM TOKEN: PRESENT"; else echo "TELEGRAM TOKEN: MISSING"; fi
          if [ -n "$TELEGRAM_CHAT_ID" ]; then echo "TELEGRAM CHAT ID: PRESENT"; else echo "TELEGRAM CHAT ID: MISSING"; fi

      - name: Run TEST LONG scanner
        env:
          TELEGRAM_BOT_TOKEN: ${{ secrets.TELEGRAM_BOT_TOKEN }}
          TELEGRAM_CHAT_ID: ${{ secrets.TELEGRAM_CHAT_ID }}
        run: python test_long_scanner.py

      - name: Compare sessions (optional report)
        if: always()
        run: |
          if [ -f test_long_signals.csv ]; then
            python compare_sessions.py || echo "compare_sessions failed (non-fatal)"
          fi

      - name: Upload scan artifacts
        if: always()
        uses: actions/upload-artifact@v4
        with:
          name: test-long-research
          path: |
            test_long_signals.csv
          if-no-files-found: ignore
          retention-days: 30

      - name: Save scanner data
        if: always()
        run: |
          git config user.name "github-actions[bot]"
          git config user.email "41898282+github-actions[bot]@users.noreply.github.com"

          for file in test_long_signals.csv; do
            if [ -f "$file" ]; then
              git add "$file"
              echo "$file found and staged."
            else
              echo "$file not found."
            fi
          done

          if ! git diff --cached --quiet; then
            git commit -m "Update TEST LONG scanner data"
            pushed=0
            for i in 1 2 3; do
              if git pull --rebase --autostash origin main && git push origin HEAD:main; then
                pushed=1
                break
              fi
              echo "push retry $i"
              sleep 3
            done
            if [ "$pushed" -ne 1 ]; then
              echo "ERROR: unable to persist scanner data after 3 attempts"
              exit 1
            fi
          else
            echo "No scanner data changes."
          fi
