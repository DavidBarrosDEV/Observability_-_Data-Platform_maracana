"""checks.py — ponto de entrada para executar todos os data quality checks.

Wrapper sobre pipeline/quality_checks.py que gera relatório human-readable
e retorna exit code não-zero se algum check FAIL.

Uso:
  python OBSERVABILITY/checks.py
  python OBSERVABILITY/checks.py --json      # saída JSON
  python OBSERVABILITY/checks.py --fail-fast # interrompe no primeiro FAIL
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

# Garante que o módulo pipeline seja encontrado
sys.path.insert(0, str(Path(__file__).parent.parent))

from pipeline.quality_checks import run_all_checks


def main() -> int:
    p = argparse.ArgumentParser(description="Executa data quality checks — Operação Maracanã")
    p.add_argument("--json", action="store_true", help="Saída em JSON")
    p.add_argument("--fail-fast", action="store_true", help="Interrompe no primeiro FAIL")
    args = p.parse_args()

    results = run_all_checks()

    if args.json:
        print(json.dumps([r.to_dict() for r in results], indent=2, ensure_ascii=False, default=str))
        return 0

    # Human-readable summary
    print("\n" + "=" * 70)
    print("  DATA QUALITY REPORT — Operação Maracanã")
    print("=" * 70)

    for r in results:
        status = "✅ PASS" if r.passed else "❌ FAIL"
        dim = f"[{r.dimension}]".ljust(16)
        print(f"  {status}  {dim} {r.check_id}: {r.message}")
        if args.fail_fast and not r.passed:
            print("\n⛔ Fail-fast: interrompendo.")
            return 1

    failures = [r for r in results if not r.passed]
    passed = len(results) - len(failures)

    print("=" * 70)
    print(f"  RESULTADO: {passed}/{len(results)} checks passaram")
    if failures:
        print(f"  FALHAS: {', '.join(r.check_id for r in failures)}")
    print("=" * 70 + "\n")

    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
