"""Эксперименты СРМП 8-9: повторы, CSV и обязательные графики."""
import argparse, csv, json, statistics, subprocess, sys
from pathlib import Path
import matplotlib.pyplot as plt

def execute(command, output):
    subprocess.run(command, check=True)
    data=json.loads(output.read_text(encoding="utf-8"))
    if not data["verified"]: raise RuntimeError("Проверка результата не пройдена")
    return data

def median(command_factory, output, repeats):
    values=[]; last=None
    for _ in range(repeats):
        last=execute(command_factory(), output)
        values.append(float(last["elapsed_seconds"]))
    return statistics.median(values), last

def save_csv(rows, path):
    with path.open("w", newline="", encoding="utf-8-sig") as f:
        w=csv.DictWriter(f, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)

def graph(x,y,title,xlabel,ylabel,path,ideal=None):
    plt.figure(figsize=(7.2,4.4)); plt.plot(x,y,marker="o",linewidth=2,label="Измерение")
    if ideal is not None:
        plt.plot(x,ideal,"--",color="#777777",label="Идеал"); plt.legend()
    plt.title(title); plt.xlabel(xlabel); plt.ylabel(ylabel); plt.grid(alpha=.25)
    plt.tight_layout(); plt.savefig(path,dpi=180); plt.close()

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--sizes",nargs="+",type=int,default=[250000,1000000,4000000])
    p.add_argument("--processes",nargs="+",type=int,default=[2,3,5])
    p.add_argument("--repeats",type=int,default=5)
    p.add_argument("--mpiexec",default="mpiexec")
    a=p.parse_args()
    out=Path("results"); out.mkdir(exist_ok=True)
    rows=[]
    for size in a.sizes:
        seq=out/"_sequential.json"
        t1,_=median(lambda s=size:[sys.executable,"sequential.py","--size",str(s),"--output",str(seq)],seq,a.repeats)
        for processes in a.processes:
            chunks=max(4,(processes-1)*4); interval=max(1,chunks//4)
            result,checkpoint=out/"_mpi.json",out/"_checkpoint.json"
            tp,data=median(lambda s=size,pn=processes,c=chunks,ci=interval:[
                a.mpiexec,"-n",str(pn),sys.executable,"mpi_fault_tolerance.py",
                "--size",str(s),"--chunks",str(c),"--fail-rank","-1",
                "--checkpoint-interval",str(ci),"--checkpoint",str(checkpoint),"--output",str(result)
            ],result,a.repeats)
            speedup=t1/tp
            rows.append({"size":size,"processes":processes,"workers":processes-1,"chunks":chunks,
                "checkpoint_interval":interval,"repeats":a.repeats,"sequential_seconds":round(t1,9),
                "parallel_seconds":round(tp,9),"speedup":round(speedup,6),
                "efficiency_percent":round(speedup/processes*100,3),"verified":data["verified"]})
    save_csv(rows,out/"benchmark.csv")
    largest=max(a.sizes); selected=[r for r in rows if r["size"]==largest]; x=[r["processes"] for r in selected]
    graph(x,[r["parallel_seconds"] for r in selected],"Время и число процессов","Процессы","Время, с",out/"time_vs_processes.png")
    graph(x,[r["speedup"] for r in selected],"Ускорение MPI","Процессы","Ускорение",out/"speedup_vs_processes.png",x)
    graph(x,[r["efficiency_percent"] for r in selected],"Эффективность MPI","Процессы","Эффективность, %",out/"efficiency_vs_processes.png")
    maxp=max(a.processes); sr=[r for r in rows if r["processes"]==maxp]
    graph([r["size"] for r in sr],[r["parallel_seconds"] for r in sr],"Время и размер задачи","Размер N","Время, с",out/"time_vs_size.png")
    fault=[]; chunks=max(4,(maxp-1)*4); interval=max(1,chunks//4)
    for label,rank in [("Без отказа",-1),("С отказом",2 if maxp>2 else 1)]:
        result,checkpoint=out/"_fault.json",out/"_fault_checkpoint.json"
        t,data=median(lambda fr=rank:[a.mpiexec,"-n",str(maxp),sys.executable,"mpi_fault_tolerance.py",
            "--size",str(largest),"--chunks",str(chunks),"--fail-rank",str(fr),"--fail-task","-1",
            "--checkpoint-interval",str(interval),"--checkpoint",str(checkpoint),"--output",str(result)],result,a.repeats)
        fault.append({"mode":label,"seconds":round(t,9),"failures":len(data["failed_workers"]),"verified":data["verified"]})
    save_csv(fault,out/"fault_overhead.csv")
    plt.figure(figsize=(6.4,4.2)); plt.bar([r["mode"] for r in fault],[r["seconds"] for r in fault],color=["#2d9d78","#e06c4f"])
    plt.ylabel("Время, с"); plt.title("Накладные расходы восстановления"); plt.tight_layout()
    plt.savefig(out/"fault_overhead.png",dpi=180); plt.close()
    print("Готово: benchmark.csv, fault_overhead.csv и 5 графиков")

if __name__=="__main__":
    main()
