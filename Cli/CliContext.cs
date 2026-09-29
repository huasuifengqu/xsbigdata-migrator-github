using Microsoft.Extensions.Configuration;
using XsBigData.Migrator.Services;

namespace XsBigData.Migrator;

/// <summary>CLI 动词执行上下文(M-4:handler 从 Program.cs 顶层闭包迁为静态方法后的取参载体)。</summary>
/// <param name="Config">应用配置(连接串/开关)。</param>
/// <param name="Args">完整命令行参数(含动词本身,select/run 等按动词名截取子参数)。</param>
/// <param name="JobsPath">作业文件路径(Migrator:JobsPath 解析结果,P-8;现仅作 JobStore 首播种子导入源)。</param>
/// <param name="Flags">--flag value 形式的参数字典。</param>
/// <param name="Store">作业真源(SQLite 作业表;技术债清单 3.1/B-9:select/run 与 daemon、网页同源)。</param>
/// <param name="Mirror">镜像引擎(N-12:CLI 与服务模式共用容器装配的同一实例)。</param>
/// <param name="Pipeline">传感器读数管道。</param>
/// <param name="Census">普查导入器。</param>
/// <param name="Seeder">台账种子导入器。</param>
/// <param name="Daemon">daemon 单例(run 动词借用其 RunJobAsync;N-11 必填依赖由容器构建)。</param>
internal sealed record CliContext(
    IConfiguration Config,
    string[] Args,
    string JobsPath,
    Dictionary<string, string> Flags,
    Services.JobStore Store,
    MirrorSync Mirror,
    SensorReadingPipeline Pipeline,
    CensusImporter Census,
    CatalogSeeder Seeder,
    SyncDaemonService Daemon);
