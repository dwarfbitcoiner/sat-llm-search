import sys
import os
import subprocess


def run_command(command):
    src_path = os.path.dirname(os.path.abspath(__file__))
    root_path = os.path.dirname(src_path)
    venv_python = os.path.join(root_path, ".venv/bin/python")

    if command.startswith("python"):
        script_name = command.replace("python ", "").strip()
        full_script_path = os.path.join(src_path, script_name)
        cmd = f"{venv_python} {full_script_path}"
    elif command.startswith("streamlit"):
        venv_streamlit = os.path.join(root_path, ".venv/bin/streamlit")
        script_part = command.replace("streamlit run ", "").strip()
        cmd = f"{venv_streamlit} run {os.path.join(src_path, script_part)}"
    else:
        cmd = command

    print(f"Executing: {cmd}")
    try:
        subprocess.run(cmd, shell=True, check=True)
    except subprocess.CalledProcessError as e:
        print(f"Command execution failed: {e}")
        sys.exit(1)


def main():
    mode = sys.argv[1].lower() if len(sys.argv) > 1 else "app"

    if mode == "process":
        run_command("python main.py")

    elif mode == "index":
        run_command("python fix_blockchain_index.py")
        run_command("python ingest_blockchain.py")

    elif mode == "all":
        run_command("python main.py")
        run_command("python fix_blockchain_index.py")
        run_command("python ingest_blockchain.py")

    elif mode == "app":
        run_command("streamlit run app.py")
    else:
        print(f"Invalid mode: {mode}. Use: process, index, all, app")


if __name__ == "__main__":
    main()