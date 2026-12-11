"""مولّد تلقائياً — مكتبة airflow_common لـ APL.

مكتبة airflow_common للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية airflow_common، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

AIRFLOW_COMMON_FUNCS = {
    "يرفلو_كومون_ليبراري_تاسك_ليبراري_قائمة_SSH_تاسك": "airflow_common.library.task.LibraryListSSHTask",
    "يرفلو_كومون_ليبراري_تاسك_ليبراري_قائمة_SSH_تاسك_ارجس": "airflow_common.library.task.LibraryListSSHTaskArgs",
    "يرفلو_كومون_ليبراري_تاسك_ليبراري_قائمة_SSH_تاسك_فاليدات_وبيراتور": "airflow_common.library.task.LibraryListSSHTask.validate_operator",
    "يرفلو_كومون_ليبراري_تاسك_ليبراري_قائمة_تاسك": "airflow_common.library.task.LibraryListTask",
    "يرفلو_كومون_ليبراري_تاسك_ليبراري_قائمة_تاسك_ارجس": "airflow_common.library.task.LibraryListTaskArgs",
    "يرفلو_كومون_ليبراري_تاسك_ليبراري_قائمة_تاسك_فاليدات_وبيراتور": "airflow_common.library.task.LibraryListTask.validate_operator",
    "يرفلو_كومون_ليبراري_تاسك_ليبراري_وبيراتور_أساس": "airflow_common.library.task.LibraryOperatorBase",
    "يرفلو_كومون_ليبراري_تاسك_ليبراري_وبيراتور_أساس_ضبط_دونستريم": "airflow_common.library.task.LibraryOperatorBase.set_downstream",
    "يرفلو_كومون_ليبراري_تاسك_ينستال_ليبراري_SSH_وبيراتور": "airflow_common.library.task.InstallLibrarySSHOperator",
    "يرفلو_كومون_ليبراري_تاسك_ينستال_ليبراري_وبيراتور": "airflow_common.library.task.InstallLibraryOperator",
    "يرفلو_كومون_ليبراري_موديل_بيب_ليبراري": "airflow_common.library.model.PipLibrary",
    "يرفلو_كومون_ليبراري_موديل_بيب_ليبراري_ينستال": "airflow_common.library.model.PipLibrary.install",
    "يرفلو_كومون_ليبراري_موديل_جيت_ريبو": "airflow_common.library.model.GitRepo",
    "يرفلو_كومون_ليبراري_موديل_جيت_ريبو_كلون": "airflow_common.library.model.GitRepo.clone",
    "يرفلو_كومون_ليبراري_موديل_كلون_ريبو": "airflow_common.library.model.clone_repo",
    "يرفلو_كومون_ليبراري_موديل_كوندا_ليبراري": "airflow_common.library.model.CondaLibrary",
    "يرفلو_كومون_ليبراري_موديل_كوندا_ليبراري_ينستال": "airflow_common.library.model.CondaLibrary.install",
    "يرفلو_كومون_ليبراري_موديل_ليبراري_قائمة": "airflow_common.library.model.LibraryList",
    "يرفلو_كومون_يرفلو_توبولوجي_كل_سوكسيس_أي_فيلور": "airflow_common.airflow.topology.all_success_any_failure",
    "يرفلو_كومون_يرفلو_توبولوجي_يف_بوتيد_دو": "airflow_common.airflow.topology.if_booted_do",
    "يرفلو_كومون_يرفلو_وبيراتورس_باس": "airflow_common.airflow.operators.Pass",
    "يرفلو_كومون_يرفلو_وبيراتورس_سكيب": "airflow_common.airflow.operators.Skip",
    "يرفلو_كومون_يرفلو_وبيراتورس_فيل": "airflow_common.airflow.operators.Fail",
    "يرفلو_كومون_ينفرا_جاورنالكتل_جاورنالكتل_كلين": "airflow_common.infra.journalctl.JournalctlClean",
    "يرفلو_كومون_ينفرا_جاورنالكتل_جاورنالكتل_كلين_SSH": "airflow_common.infra.journalctl.JournalctlCleanSSH",
    "يرفلو_كومون_ينفرا_جاورنالكتل_جاورنالكتل_كلين_SSH_تاسك": "airflow_common.infra.journalctl.JournalctlCleanSSHTask",
    "يرفلو_كومون_ينفرا_جاورنالكتل_جاورنالكتل_كلين_SSH_تاسك_ارجس": "airflow_common.infra.journalctl.JournalctlCleanSSHTaskArgs",
    "يرفلو_كومون_ينفرا_جاورنالكتل_جاورنالكتل_كلين_SSH_تاسك_فاليدات_وبيراتور": "airflow_common.infra.journalctl.JournalctlCleanSSHTask.validate_operator",
    "يرفلو_كومون_ينفرا_جاورنالكتل_جاورنالكتل_كلين_تاسك": "airflow_common.infra.journalctl.JournalctlCleanTask",
    "يرفلو_كومون_ينفرا_جاورنالكتل_جاورنالكتل_كلين_تاسك_ارجس": "airflow_common.infra.journalctl.JournalctlCleanTaskArgs",
    "يرفلو_كومون_ينفرا_جاورنالكتل_جاورنالكتل_كلين_تاسك_فاليدات_وبيراتور": "airflow_common.infra.journalctl.JournalctlCleanTask.validate_operator",
    "يرفلو_كومون_ينفرا_جاورنالكتل_كلين_جاورنالكتل": "airflow_common.infra.journalctl.clean_journalctl",
    "يرفلو_كومون_ينفرا_ديسك_ديسك_وساج_تشيك": "airflow_common.infra.disk.DiskUsageCheck",
    "يرفلو_كومون_ينفرا_ديسك_ديسك_وساج_تشيك_SSH": "airflow_common.infra.disk.DiskUsageCheckSSH",
    "يرفلو_كومون_ينفرا_ديسك_ديسك_وساج_تشيك_SSH_تاسك": "airflow_common.infra.disk.DiskUsageCheckSSHTask",
    "يرفلو_كومون_ينفرا_ديسك_ديسك_وساج_تشيك_SSH_تاسك_ارجس": "airflow_common.infra.disk.DiskUsageCheckSSHTaskArgs",
    "يرفلو_كومون_ينفرا_ديسك_ديسك_وساج_تشيك_SSH_تاسك_فاليدات_وبيراتور": "airflow_common.infra.disk.DiskUsageCheckSSHTask.validate_operator",
    "يرفلو_كومون_ينفرا_ديسك_ديسك_وساج_تشيك_تاسك": "airflow_common.infra.disk.DiskUsageCheckTask",
    "يرفلو_كومون_ينفرا_ديسك_ديسك_وساج_تشيك_تاسك_ارجس": "airflow_common.infra.disk.DiskUsageCheckTaskArgs",
    "يرفلو_كومون_ينفرا_ديسك_ديسك_وساج_تشيك_تاسك_فاليدات_وبيراتور": "airflow_common.infra.disk.DiskUsageCheckTask.validate_operator",
    "يرفلو_كومون_ينفرا_ديسك_ديسك_وساج_تشيك_كوماند": "airflow_common.infra.disk.disk_usage_check_command",
    "يرفلو_كومون_ينفرا_ريبوت_ريبوت": "airflow_common.infra.reboot.Reboot",
    "يرفلو_كومون_ينفرا_ريبوت_ريبوت_SSH": "airflow_common.infra.reboot.RebootSSH",
    "يرفلو_كومون_ينفرا_ريبوت_ريبوت_SSH_تاسك": "airflow_common.infra.reboot.RebootSSHTask",
    "يرفلو_كومون_ينفرا_ريبوت_ريبوت_SSH_تاسك_ارجس": "airflow_common.infra.reboot.RebootSSHTaskArgs",
    "يرفلو_كومون_ينفرا_ريبوت_ريبوت_SSH_تاسك_فاليدات_وبيراتور": "airflow_common.infra.reboot.RebootSSHTask.validate_operator",
    "يرفلو_كومون_ينفرا_ريبوت_ريبوت_تاسك": "airflow_common.infra.reboot.RebootTask",
    "يرفلو_كومون_ينفرا_ريبوت_ريبوت_تاسك_ارجس": "airflow_common.infra.reboot.RebootTaskArgs",
    "يرفلو_كومون_ينفرا_ريبوت_ريبوت_تاسك_فاليدات_وبيراتور": "airflow_common.infra.reboot.RebootTask.validate_operator",
    "يرفلو_كومون_ينفرا_ريبوت_ريبوت_كوماند": "airflow_common.infra.reboot.reboot_command",
    "يرفلو_كومون_ينفرا_سيستيمكتل_سيستيمكتل": "airflow_common.infra.systemctl.Systemctl",
    "يرفلو_كومون_ينفرا_سيستيمكتل_سيستيمكتل_SSH": "airflow_common.infra.systemctl.SystemctlSSH",
    "يرفلو_كومون_ينفرا_سيستيمكتل_سيستيمكتل_SSH_تاسك": "airflow_common.infra.systemctl.SystemctlSSHTask",
    "يرفلو_كومون_ينفرا_سيستيمكتل_سيستيمكتل_SSH_تاسك_ارجس": "airflow_common.infra.systemctl.SystemctlSSHTaskArgs",
    "يرفلو_كومون_ينفرا_سيستيمكتل_سيستيمكتل_SSH_تاسك_فاليدات_وبيراتور": "airflow_common.infra.systemctl.SystemctlSSHTask.validate_operator",
    "يرفلو_كومون_ينفرا_سيستيمكتل_سيستيمكتل_تاسك": "airflow_common.infra.systemctl.SystemctlTask",
    "يرفلو_كومون_ينفرا_سيستيمكتل_سيستيمكتل_تاسك_ارجس": "airflow_common.infra.systemctl.SystemctlTaskArgs",
    "يرفلو_كومون_ينفرا_سيستيمكتل_سيستيمكتل_تاسك_فاليدات_وبيراتور": "airflow_common.infra.systemctl.SystemctlTask.validate_operator",
    "يرفلو_كومون_ينفرا_سيستيمكتل_سيستيمكتل_كوماند": "airflow_common.infra.systemctl.systemctl_command",
    "يرفلو_كومون_ينفرا_كلينوب_ملف_كلينوب": "airflow_common.infra.cleanup.FileCleanup",
    "يرفلو_كومون_ينفرا_كلينوب_ملف_كلينوب_SSH": "airflow_common.infra.cleanup.FileCleanupSSH",
    "يرفلو_كومون_ينفرا_كلينوب_ملف_كلينوب_SSH_تاسك": "airflow_common.infra.cleanup.FileCleanupSSHTask",
    "يرفلو_كومون_ينفرا_كلينوب_ملف_كلينوب_SSH_تاسك_ارجس": "airflow_common.infra.cleanup.FileCleanupSSHTaskArgs",
    "يرفلو_كومون_ينفرا_كلينوب_ملف_كلينوب_SSH_تاسك_فاليدات_وبيراتور": "airflow_common.infra.cleanup.FileCleanupSSHTask.validate_operator",
    "يرفلو_كومون_ينفرا_كلينوب_ملف_كلينوب_تاسك": "airflow_common.infra.cleanup.FileCleanupTask",
    "يرفلو_كومون_ينفرا_كلينوب_ملف_كلينوب_تاسك_ارجس": "airflow_common.infra.cleanup.FileCleanupTaskArgs",
    "يرفلو_كومون_ينفرا_كلينوب_ملف_كلينوب_تاسك_فاليدات_وبيراتور": "airflow_common.infra.cleanup.FileCleanupTask.validate_operator",
    "يرفلو_كومون_ينفرا_كلينوب_ملف_كلينوب_كوماند": "airflow_common.infra.cleanup.file_cleanup_command",
    "يرفلو_كومون_ينفرا_لاونتشكتل_لونتشي": "airflow_common.infra.launchctl.Lunchy",
    "يرفلو_كومون_ينفرا_لاونتشكتل_لونتشي_SSH": "airflow_common.infra.launchctl.LunchySSH",
    "يرفلو_كومون_ينفرا_لاونتشكتل_لونتشي_SSH_تاسك": "airflow_common.infra.launchctl.LunchySSHTask",
    "يرفلو_كومون_ينفرا_لاونتشكتل_لونتشي_SSH_تاسك_ارجس": "airflow_common.infra.launchctl.LunchySSHTaskArgs",
    "يرفلو_كومون_ينفرا_لاونتشكتل_لونتشي_SSH_تاسك_فاليدات_وبيراتور": "airflow_common.infra.launchctl.LunchySSHTask.validate_operator",
    "يرفلو_كومون_ينفرا_لاونتشكتل_لونتشي_تاسك": "airflow_common.infra.launchctl.LunchyTask",
    "يرفلو_كومون_ينفرا_لاونتشكتل_لونتشي_تاسك_ارجس": "airflow_common.infra.launchctl.LunchyTaskArgs",
    "يرفلو_كومون_ينفرا_لاونتشكتل_لونتشي_تاسك_فاليدات_وبيراتور": "airflow_common.infra.launchctl.LunchyTask.validate_operator",
    "يرفلو_كومون_ينفرا_لاونتشكتل_لونتشي_كوماند": "airflow_common.infra.launchctl.lunchy_command",
}

AIRFLOW_COMMON_CONSTS = {
    "يرفلو_كومون_ليبراري_تاسك_TYPE_تشيكينج": "airflow_common.library.task.TYPE_CHECKING",
    "يرفلو_كومون_يرفلو_توبولوجي_TYPE_تشيكينج": "airflow_common.airflow.topology.TYPE_CHECKING",
    "يرفلو_كومون_يرفلو_وبيراتورس_TYPE_تشيكينج": "airflow_common.airflow.operators.TYPE_CHECKING",
    "يرفلو_كومون_ينفرا_جاورنالكتل_TYPE_تشيكينج": "airflow_common.infra.journalctl.TYPE_CHECKING",
    "يرفلو_كومون_ينفرا_ديسك_TYPE_تشيكينج": "airflow_common.infra.disk.TYPE_CHECKING",
    "يرفلو_كومون_ينفرا_ريبوت_TYPE_تشيكينج": "airflow_common.infra.reboot.TYPE_CHECKING",
    "يرفلو_كومون_ينفرا_سيستيمكتل_TYPE_تشيكينج": "airflow_common.infra.systemctl.TYPE_CHECKING",
    "يرفلو_كومون_ينفرا_كلينوب_TYPE_تشيكينج": "airflow_common.infra.cleanup.TYPE_CHECKING",
    "يرفلو_كومون_ينفرا_لاونتشكتل_TYPE_تشيكينج": "airflow_common.infra.launchctl.TYPE_CHECKING",
}

IMPORT_MODULES = ['airflow_common', 'airflow_common.airflow.operators', 'airflow_common.airflow.topology', 'airflow_common.infra.cleanup', 'airflow_common.infra.disk', 'airflow_common.infra.journalctl', 'airflow_common.infra.launchctl', 'airflow_common.infra.reboot', 'airflow_common.infra.systemctl', 'airflow_common.library.model', 'airflow_common.library.task']
IMPORT_CHECK = r"(?<![\w.])(?:airflow_common)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

AIRFLOW_COMMON_HELP = [
    "# airflow_common - مكتبة airflow_common للغة APL",
]

_AIRFLOW_COMMON_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _airflow_common_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in AIRFLOW_COMMON_CONSTS:
        return AIRFLOW_COMMON_CONSTS[word]
    if word in AIRFLOW_COMMON_FUNCS:
        return AIRFLOW_COMMON_FUNCS[word] + (open_paren or "")
    return match.group(0)


def AIRFLOW_COMMON_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _AIRFLOW_COMMON_TOKEN.sub(_airflow_common_replace, text)
