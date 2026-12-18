// # (C) 2025 ghzserg https://github.com/ghzserg/zmod/
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <time.h>
#include <sys/time.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <pthread.h>
#include "cJSON.h"

#define BUFFER_SIZE 10240
#define ACC_MAX  (512 * 1024) // максимум накопителя потока
#define ACC_KEEP (32 * 1024)  // больше этого размера накопитель освобождается
#define RECONNECT_DELAY 10

void save_to_file(cJSON *data, const char *filename);

pthread_mutex_t sock_mutex = PTHREAD_MUTEX_INITIALIZER; // [[1]]
char* str_request=NULL;
int sockfd=-1;
int stop = 1;
int use_mesh = 0;
int en = 1;
cJSON *request=NULL;
static cJSON *print_snapshot = NULL;

#include <stdio.h>
#include <stdarg.h>
#include <sys/time.h>
#include <time.h>
#include <stdlib.h>

// Структура для хранения пар строк
typedef struct {
    const char *ru;
    const char *en;
} LangPair;

static const LangPair langStrings[] = {
    {"  -f          Запустить в режиме не демона\n", "  -f          Run in non-daemon mode\n"},
    {"  --help      Показать эту справку\n", "  --help      Show this help message\n"},
    {"  --log <file>    Указать путь к каталогу логов (%s)\n", "  --log <file>    Specify log directory path (%s)\n"},
    {"  --not-save  Отключить сохранение\n", "  --not-save  Disable saving\n"},
    {"  --save      Сохранять данные печати\n", "  --save      Save print data\n"},
    {"  --save-json <file> Указать путь к JSON-файлу (%s)\n", "  --save-json <file> Specify JSON file path (%s)\n"},
    {"  --save-mesh <file> Указать путь к MESH-файлу (%s)\n", "  --save-mesh <file> Specify MESH file path (%s)\n"},
    {"  --socket <path> Указать путь к сокету (%s)\n", "  --socket <path> Specify socket path (%s)\n"},
    {"Не удалось открыть файл", "Failed to open file"},
    {"Не удалось открыть файл для записи", "Failed to open file for writing"},
    {"Использование: %s \n", "Usage: %s \n"},
    {"Неверные значения '%s'", "Invalid values for '%s'"},
    {"Опции:\n", "Options:\n"},
    {"Отсутствует '%s'", "Missing '%s'"},
    {"Отсутствует или неверная скорость вентилятора", "Missing or invalid fan speed"},
    {"Отсутствует или неверный '%s'", "Missing or invalid '%s'"},
    {"Отсутствует объект верхнего уровня", "Missing top-level object"},
    {"Отсутствуют или неверные '%s'", "Missing or invalid '%s'"},
    {"Отсутствуют или неверные параметры ретракции", "Missing or invalid retraction parameters"},
    {"Ошибка добавления '%s'", "Error adding '%s'"},
    {"Ошибка отправки\n", "Send error\n"},
    {"Ошибка печати", "Print error"},
    {"Ошибка создания потока записи. Попытка переподключения через %d секунд...", "Error creating write thread. Reconnecting in %d seconds..."},
    {"Ошибка: Для опции --log требуется путь\n", "Error: --log option requires a path\n"},
    {"Ошибка: Для опции --save-json требуется путь\n", "Error: --save-json option requires a path\n"},
    {"Ошибка: Для опции --save-mesh требуется путь\n", "Error: --save-mesh option requires a path\n"},
    {"Ошибка: Для опции --socket требуется путь\n", "Error: --socket option requires a path\n"},
    {"Ошибка: Не удалось создать сокет.", "Error: Failed to create socket"},
    {"Ошибка: Не удалось открыть файл логов.", "Error: Failed to open log file"},
    {"Ошибка: Не удалось отправить запрос на подписку. Попытка переподключения через %d секунд...", "Error: Failed to send subscription request. Reconnecting in %d seconds..."},
    {"Ошибка: Не удалось подключиться к сокету %s. Попытка переподключения через %d секунд...", "Error: Failed to connect to socket %s. Reconnecting in %d seconds..."},
    {"Ошибка: Не удалось прочитать данные из сокета.", "Error: Failed to read data from socket"},
    {"Печать завершена", "Print completed"},
    {"Печать отменена", "Print canceled"},
    {"Подключение установлено. Отправляю запрос на подписку...", "Connection established. Sending subscription request..."},
    {"Подписка выполнена. Ожидаю сообщения...", "Subscription completed. Waiting for messages..."},
    {"Попытка переподключения через %d секунд...", "Attempting to reconnect in %d seconds..."},
    {"Принтер в ожидании", "Printer is idle"},
    {"Принтер на паузе", "Printer is paused"},
    {"Принтер печатает", "Printer is printing"},
    {"Программа запущена без записи данных восстановления.", "Program started without recovery data saving"},
    {"Программа запущена в режиме записи данных восстановления.", "Program started in recovery data saving mode"},
    {"Соединение закрыто сервером.", "Connection closed by server"},
    {"Сохранена карта стола: %s", "Bed mesh saved: %s"},
};

const char *_lang(const char *msg) {
    for (size_t i = 0; i < sizeof(langStrings)/sizeof(LangPair); i++) {
        if (strcmp(langStrings[i].ru, msg) == 0) {
            return en ? langStrings[i].en : langStrings[i].ru;
        }
    }
    return msg; // Если перевод не найден
}

int printlog(FILE *stream, const char *format, ...) {
    struct timeval tv;
    gettimeofday(&tv, NULL);

    struct tm timeinfo;
    localtime_r(&tv.tv_sec, &timeinfo); // Используем thread-safe версию

    char time_str[20];
    strftime(time_str, sizeof(time_str), "%H:%M:%S", &timeinfo);
    long milliseconds = tv.tv_usec / 1000;

    va_list args;
    va_start(args, format);
    int user_len = vsnprintf(NULL, 0, format, args);
    va_end(args);

    if (user_len < 0) {
        return -1;
    }

    size_t needed = user_len + 1; // +1 для нулевого байта
    char *user_buf = malloc(needed);
    if (!user_buf) {
        return -1;
    }

    va_start(args, format);
    vsnprintf(user_buf, needed, format, args);
    va_end(args);

    int result = fprintf(stream, "\n[%s.%03ld] %s", time_str, milliseconds, user_buf);
    free(user_buf);

    return result;
}

#include <errno.h>
#include <sys/klog.h>
#ifndef SEEK_DATA
#define SEEK_DATA 3 // нужен _GNU_SOURCE, значение фиксировано в ядре
#endif
#include <sys/sysinfo.h> // Добавьте в начало файла, если ещё нет

void run_debug(FILE *log_file) {
    char buf[4096];

    // 1. ps aux
    FILE *fp = popen("ps aux", "r");
    if (fp) {
        printlog(log_file, "=== ps aux ===\n");
        while (fgets(buf, sizeof(buf), fp) != NULL) {
            fprintf(log_file, "  %s", buf);
        }
        pclose(fp);
    }

    // 2. free -m
    fp = popen("free -m", "r");
    if (fp) {
        printlog(log_file, "=== free -m ===\n");
        while (fgets(buf, sizeof(buf), fp) != NULL) {
            fprintf(log_file, "  %s", buf);
        }
        pclose(fp);
    }

    // 3. Аналог dmesg -T -c с реальным временем событий
    struct sysinfo si;
    if (sysinfo(&si) != 0) {
        printlog(log_file, "[WARN] sysinfo() failed, kernel timestamps will be inaccurate\n");
        return;
    }
    time_t boot_epoch = time(NULL) - si.uptime;

    int kmsg_fd = open("/dev/kmsg", O_RDONLY | O_NONBLOCK);
    if (kmsg_fd < 0) {
        printlog(log_file, "[WARN] Не удалось открыть /dev/kmsg (нужны root/CAP_SYSLOG)\n");
        return;
    }

    // Аналог dmesg -c: чтение /dev/kmsg ничего не очищает, поэтому
    //  1) SEEK_DATA пропускает всё, что было до последнего клира;
    //  2) после чтения делаем SYSLOG_ACTION_CLEAR (klogctl(5)) - нужен CAP_SYSLOG.
    // seq запоминаем как запасной вариант на случай, если клир не удался.
    lseek(kmsg_fd, 0, SEEK_DATA);
    static unsigned long long last_kmsg_seq = 0;
    static int kmsg_seq_valid = 0;

    printlog(log_file, "=== Kernel Messages ===\n");
    ssize_t n;
    for (;;) {
        n = read(kmsg_fd, buf, sizeof(buf) - 1);
        if (n < 0 && errno == EPIPE) continue; // часть записей перезаписана кольцом, читаем дальше
        if (n <= 0) break;                     // EAGAIN - записи кончились
        buf[n] = '\0';

        // Формат kmsg: <priority>,<seq>,<timestamp_us>,<flags>;<message>
        char *c1 = strchr(buf, ',');
        if (!c1) continue;
        char *c2 = strchr(c1 + 1, ',');
        if (!c2) continue;

        unsigned long long seq = strtoull(c1 + 1, NULL, 10);
        if (kmsg_seq_valid && seq <= last_kmsg_seq) continue; // уже выводили
        last_kmsg_seq = seq;
        kmsg_seq_valid = 1;

        long long ts_us = atoll(c2 + 1);
        char *msg = strchr(buf, ';');
        if (!msg) continue;
        msg++;

        // Берём только первую строку (дальше идут служебные " KEY=VALUE")
        char *nl = strchr(msg, '\n');
        if (nl) *nl = '\0';
        if (msg[0] == '\0') continue;

        // Конвертация в абсолютное время
        time_t msg_epoch = boot_epoch + (ts_us / 1000000);
        long ms = (ts_us % 1000000) / 1000;

        struct tm tm_info;
        localtime_r(&msg_epoch, &tm_info);
        char time_str[20];
        strftime(time_str, sizeof(time_str), "%H:%M:%S", &tm_info);

        // Формат ИДЕНТИЧНЫЙ printlog: [%HH:MM:SS.mmm]
        fprintf(log_file, "[%s.%03ld] %s\n", time_str, ms, msg);
    }
    close(kmsg_fd);
    if (klogctl(5 /* SYSLOG_ACTION_CLEAR */, NULL, 0) < 0) {
        printlog(log_file, "[WARN] klogctl(CLEAR) failed: %s\n", strerror(errno));
    }
    fflush(log_file);
}



// Новая функция для обработки переносов строк и добавления пробелов
void process_newlines_and_spaces(const char *input, char *output) {
    int i = 0, j = 0;
    while (input[i]) {
        if (input[i] == '\n') {
            output[j++] = '\n';
            for (int k = 0; k < 15; k++) {
                output[j++] = ' ';
            }
            i++;
        } else {
            output[j++] = input[i++];
        }
    }
    output[j] = '\0';
}

// Функция для управления файлами логов
FILE * manage_log_files(char * log_dir) {
    char old_file[256], new_file[256];

    // Удаление файла console.6.log, если он существует
    snprintf(old_file, sizeof(old_file), "%sconsole.6.log", log_dir);
    remove(old_file);

    // Переименование файлов логов
    for (int i = 5; i >= 0; i--) {
        snprintf(old_file, sizeof(old_file), "%sconsole.%d.log", log_dir, i);
        snprintf(new_file, sizeof(new_file), "%sconsole.%d.log", log_dir, i + 1);
        rename(old_file, new_file);
    }

    // Переименование основного файла лога
    snprintf(old_file, sizeof(old_file), "%sconsole.log", log_dir);
    snprintf(new_file, sizeof(new_file), "%sconsole.1.log", log_dir);
    rename(old_file, new_file);

    return fopen(old_file, "wt");
}

void create_json_request() {
    if (str_request) {
        free(str_request); // Освободить предыдущие данные
        str_request = NULL;
    }
    // Создаем JSON-запрос
    request = cJSON_CreateObject();
    if (!request) {
        return;
    }

    cJSON_AddNumberToObject(request, "id", 3);
    cJSON_AddStringToObject(request, "method", "objects/query");

    cJSON *params = cJSON_CreateObject();
    cJSON_AddItemToObject(request, "params", params);

    cJSON *objects = cJSON_CreateObject();
    cJSON_AddItemToObject(params, "objects", objects);

    cJSON *exclude_object_array = cJSON_CreateArray();
    cJSON *item = cJSON_CreateString("excluded_objects");
    cJSON_AddItemToArray(exclude_object_array, item);
    cJSON_AddItemToObject(objects, "exclude_object", exclude_object_array);

    cJSON *gcode_move_array = cJSON_CreateArray();
    cJSON_AddItemToArray(gcode_move_array, cJSON_CreateString("gcode_position"));
    cJSON_AddItemToArray(gcode_move_array, cJSON_CreateString("absolute_coordinates"));
    cJSON_AddItemToArray(gcode_move_array, cJSON_CreateString("absolute_extrude"));
    cJSON_AddItemToArray(gcode_move_array, cJSON_CreateString("homing_origin"));
    cJSON_AddItemToArray(gcode_move_array, cJSON_CreateString("extrude_factor"));
    cJSON_AddItemToArray(gcode_move_array, cJSON_CreateString("speed_factor"));
    cJSON_AddItemToObject(objects, "gcode_move", gcode_move_array);

    cJSON *toolhead_array = cJSON_CreateArray();
    cJSON_AddItemToArray(toolhead_array, cJSON_CreateString("position"));
    cJSON_AddItemToObject(objects, "toolhead", toolhead_array);

    cJSON *color_array = cJSON_CreateArray();
    cJSON_AddItemToArray(color_array, cJSON_CreateString("active_tool_id"));
    cJSON_AddItemToObject(objects, "zmod_color", color_array);

    cJSON *heater_bed_array = cJSON_CreateArray();
    cJSON_AddItemToArray(heater_bed_array, cJSON_CreateString("target"));
    cJSON_AddItemToObject(objects, "heater_bed", heater_bed_array);

    cJSON *extruder_array = cJSON_CreateArray();
    cJSON_AddItemToArray(extruder_array, cJSON_CreateString("pressure_advance"));
    cJSON_AddItemToArray(extruder_array, cJSON_CreateString("smooth_time"));
    cJSON_AddItemToArray(extruder_array, cJSON_CreateString("target"));
    cJSON_AddItemToObject(objects, "extruder", extruder_array);

    cJSON *extruder1_array = cJSON_CreateArray();
    cJSON_AddItemToArray(extruder1_array, cJSON_CreateString("target"));
    cJSON_AddItemToObject(objects, "extruder1", extruder1_array);

    cJSON *extruder2_array = cJSON_CreateArray();
    cJSON_AddItemToArray(extruder2_array, cJSON_CreateString("target"));
    cJSON_AddItemToObject(objects, "extruder2", extruder2_array);

    cJSON *extruder3_array = cJSON_CreateArray();
    cJSON_AddItemToArray(extruder3_array, cJSON_CreateString("target"));
    cJSON_AddItemToObject(objects, "extruder3", extruder3_array);

    cJSON *fan_array = cJSON_CreateArray();
    cJSON_AddItemToArray(fan_array, cJSON_CreateString("speed"));
    cJSON_AddItemToObject(objects, "fan_generic fanM106", fan_array);

    cJSON *chamber_fan_array = cJSON_CreateArray();
    cJSON_AddItemToArray(chamber_fan_array, cJSON_CreateString("speed"));
    cJSON_AddItemToObject(objects, "fan_generic chamber_fan", chamber_fan_array);

    cJSON *chamber_cool_fan_array = cJSON_CreateArray();
    cJSON_AddItemToArray(chamber_cool_fan_array, cJSON_CreateString("speed"));
    cJSON_AddItemToObject(objects, "fan_generic chamber_cool_fan", chamber_cool_fan_array);

    cJSON_AddNullToObject(objects, "firmware_retraction");

    cJSON *print_stats_array = cJSON_CreateArray();
    cJSON_AddItemToArray(print_stats_array, cJSON_CreateString("state"));
    cJSON_AddItemToObject(objects, "print_stats", print_stats_array);

    cJSON *bed_mesh_array = cJSON_CreateArray();
    cJSON_AddItemToArray(bed_mesh_array, cJSON_CreateString("profile_name"));
    cJSON_AddItemToObject(objects, "bed_mesh", bed_mesh_array);

    cJSON *virtual_sdcard_array = cJSON_CreateArray();
    cJSON_AddItemToArray(virtual_sdcard_array, cJSON_CreateString("file_path"));
    cJSON_AddItemToArray(virtual_sdcard_array, cJSON_CreateString("file_position"));
    cJSON_AddItemToObject(objects, "virtual_sdcard", virtual_sdcard_array);
    str_request = cJSON_PrintUnformatted(request);
    cJSON_Delete(request);
}

// Функция для создания result объекта
void create_result(cJSON *status, FILE *log_file, const char *filename) {
    cJSON *gcode_move = cJSON_GetObjectItemCaseSensitive(status, "gcode_move");

    cJSON *extruder = cJSON_GetObjectItemCaseSensitive(status, "extruder");
    cJSON *extruder1 = cJSON_GetObjectItemCaseSensitive(status, "extruder1");
    cJSON *extruder2 = cJSON_GetObjectItemCaseSensitive(status, "extruder2");
    cJSON *extruder3 = cJSON_GetObjectItemCaseSensitive(status, "extruder3");

    cJSON *firmware_retraction = cJSON_GetObjectItemCaseSensitive(status, "firmware_retraction");
    cJSON *virtual_sdcard = cJSON_GetObjectItemCaseSensitive(status, "virtual_sdcard");
    cJSON *heater_bed = cJSON_GetObjectItemCaseSensitive(status, "heater_bed");

    cJSON *fan = cJSON_GetObjectItemCaseSensitive(status, "fan_generic fanM106");
    cJSON *chamber_fan = cJSON_GetObjectItemCaseSensitive(status, "fan_generic chamber_fan");
    cJSON *chamber_cool_fan = cJSON_GetObjectItemCaseSensitive(status, "fan_generic chamber_cool_fan");

    cJSON *bed_mesh = cJSON_GetObjectItemCaseSensitive(status, "bed_mesh");
    cJSON *exclude_object = cJSON_GetObjectItemCaseSensitive(status, "exclude_object");

    if (!gcode_move ||
        !extruder || !extruder1 || !extruder2 || !extruder3 ||
        !firmware_retraction || !virtual_sdcard || !heater_bed ||
        !fan || !chamber_fan || !chamber_cool_fan ||
        !bed_mesh || !exclude_object
       ) {
        printlog(log_file, _lang("Отсутствует объект верхнего уровня"));
        return;
    }

    cJSON *result = cJSON_CreateObject();
    if (!result) return;

    cJSON *tool = cJSON_GetObjectItem(cJSON_GetObjectItem(status, "zmod_color"), "active_tool_id");
    cJSON *pause_z = cJSON_GetArrayItem(cJSON_GetObjectItem(cJSON_GetObjectItem(status, "toolhead"), "position"), 2);
    if (cJSON_IsNumber(pause_z))
        cJSON_AddNumberToObject(result, "pause_z", pause_z->valuedouble);
    if (cJSON_IsNumber(tool) && tool->valueint >= 0 && tool->valueint < 4)
        cJSON_AddNumberToObject(result, "print_extruder", tool->valueint);
    else {
        cJSON *previous = cJSON_GetObjectItem(print_snapshot, "print_extruder");
        if (cJSON_IsNumber(previous))
            cJSON_AddNumberToObject(result, "print_extruder", previous->valueint);
    }

    // exclude_object -> excluded_objects
    cJSON *excluded_objects = cJSON_GetObjectItemCaseSensitive(exclude_object, "excluded_objects");
    if (!excluded_objects || !cJSON_IsArray(excluded_objects)) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Отсутствует или неверный '%s'"), "excluded_objects");
        return;
    }
    cJSON *excluded_objects_dup = cJSON_Duplicate(excluded_objects, cJSON_True);
    if (!cJSON_AddItemToObject(result, "excluded_objects", excluded_objects_dup)) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Ошибка добавления '%s'"), "excluded_objects");
        return;
    }

    // Проверка 'gcode_position'
    cJSON *position = cJSON_GetObjectItemCaseSensitive(gcode_move, "gcode_position");
    if (!position || !cJSON_IsArray(position)) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Отсутствует или неверный '%s'"), "gcode_position");
        return;
    }
    cJSON *position_dup = cJSON_Duplicate(position, 1);
    if (!cJSON_AddItemToObject(result, "position", position_dup)) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Ошибка добавления '%s'"), "position");
        return;
    }

    // Проверка 'absolute_coordinates'
    cJSON *absolute_coords = cJSON_GetObjectItemCaseSensitive(gcode_move, "absolute_coordinates");
    if (!absolute_coords) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Отсутствует '%s'"), "absolute_coordinates");
        return;
    }
    if (!cJSON_AddBoolToObject(result, "absolute_coords", cJSON_IsTrue(absolute_coords))) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Ошибка добавления '%s'"), "absolute_coords");
        return;
    }

    // Проверка 'absolute_extrude'
    cJSON *e_mode = cJSON_GetObjectItemCaseSensitive(gcode_move, "absolute_extrude");
    if (!e_mode) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Отсутствует '%s'"), "absolute_extrude");
        return;
    }
    if (!cJSON_AddStringToObject(result, "e_mode", cJSON_IsTrue(e_mode) ? "absolute" : "relative")) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Ошибка добавления '%s'"), "e_mode");
        return;
    }

    // Проверка 'homing_origin'
    cJSON *homing_origin = cJSON_GetObjectItemCaseSensitive(gcode_move, "homing_origin");
    if (!homing_origin || !cJSON_IsArray(homing_origin) || cJSON_GetArraySize(homing_origin) < 3) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Отсутствует или неверный '%s'"), "homing_origin");
        return;
    }
    cJSON *gcode_offset = cJSON_CreateObject();
    if (!gcode_offset) {
        cJSON_Delete(result);
        return;
    }
    cJSON *x = cJSON_GetArrayItem(homing_origin, 0);
    cJSON *y = cJSON_GetArrayItem(homing_origin, 1);
    cJSON *z = cJSON_GetArrayItem(homing_origin, 2);
    if (!x || !y || !z || !cJSON_IsNumber(x) || !cJSON_IsNumber(y) || !cJSON_IsNumber(z)) {
        cJSON_Delete(gcode_offset);
        cJSON_Delete(result);
        printlog(log_file, _lang("Неверные значения '%s'"), "homing_origin");
        return;
    }
    if (!cJSON_AddNumberToObject(gcode_offset, "x_offset", x->valuedouble) ||
        !cJSON_AddNumberToObject(gcode_offset, "y_offset", y->valuedouble) ||
        !cJSON_AddNumberToObject(gcode_offset, "z_offset", z->valuedouble) ||
        !cJSON_AddItemToObject(result, "gcode_offset", gcode_offset)) {
        cJSON_Delete(gcode_offset);
        cJSON_Delete(result);
        printlog(log_file, _lang("Ошибка добавления '%s'"), "gcode_offset");
        return;
    }

    // Проверка 'pressure_advance' и 'smooth_time'
    cJSON *pa = cJSON_GetObjectItemCaseSensitive(extruder, "pressure_advance");
    cJSON *st = cJSON_GetObjectItemCaseSensitive(extruder, "smooth_time");
    if (!pa || !cJSON_IsNumber(pa) || !st || !cJSON_IsNumber(st)) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Отсутствует или неверный '%s'"), "pressure_advance'/'smooth_time");
        return;
    }
    cJSON *pressure_advance = cJSON_CreateObject();
    if (!pressure_advance ||
        !cJSON_AddNumberToObject(pressure_advance, "value", pa->valuedouble) ||
        !cJSON_AddNumberToObject(pressure_advance, "smooth_time", st->valuedouble) ||
        !cJSON_AddItemToObject(result, "pressure_advance", pressure_advance)) {
        cJSON_Delete(pressure_advance);
        cJSON_Delete(result);
        printlog(log_file, _lang("Ошибка добавления '%s'"), "pressure_advance");
        return;
    }

    // Проверка параметров ретракции
    cJSON *rl = cJSON_GetObjectItemCaseSensitive(firmware_retraction, "retract_length");
    cJSON *rs = cJSON_GetObjectItemCaseSensitive(firmware_retraction, "retract_speed");
    cJSON *uel = cJSON_GetObjectItemCaseSensitive(firmware_retraction, "unretract_extra_length");
    cJSON *us = cJSON_GetObjectItemCaseSensitive(firmware_retraction, "unretract_speed");
    if (!rl || !cJSON_IsNumber(rl) || !rs || !cJSON_IsNumber(rs) || 
        !uel || !cJSON_IsNumber(uel) || !us || !cJSON_IsNumber(us)) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Отсутствуют или неверные параметры ретракции"));
        return;
    }
    cJSON *retract_params = cJSON_CreateObject();
    if (!retract_params ||
        !cJSON_AddNumberToObject(retract_params, "retract_length", rl->valuedouble) ||
        !cJSON_AddNumberToObject(retract_params, "retract_speed", rs->valuedouble) ||
        !cJSON_AddNumberToObject(retract_params, "unretract_length", uel->valuedouble) ||
        !cJSON_AddNumberToObject(retract_params, "unretract_speed", us->valuedouble) ||
        !cJSON_AddItemToObject(result, "retract_params", retract_params)) {
        cJSON_Delete(retract_params);
        cJSON_Delete(result);
        printlog(log_file, _lang("Ошибка добавления '%s'"), "retract_params");
        return;
    }

    // Проверка параметров файла
    cJSON *fp = cJSON_GetObjectItemCaseSensitive(virtual_sdcard, "file_position");
    cJSON *fpath = cJSON_GetObjectItemCaseSensitive(virtual_sdcard, "file_path");
    if (!fp || !cJSON_IsNumber(fp) || !fpath || !cJSON_IsString(fpath)) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Отсутствуют или неверные '%s'"), "file_position'/'file_path");
        return;
    }
    cJSON *file_params = cJSON_CreateObject();
    if (!file_params ||
        !cJSON_AddNumberToObject(file_params, "file_position", fp->valuedouble) ||
        !cJSON_AddStringToObject(file_params, "file_path", fpath->valuestring) ||
        !cJSON_AddItemToObject(result, "file_params", file_params)) {
        cJSON_Delete(file_params);
        cJSON_Delete(result);
        printlog(log_file, _lang("Ошибка добавления '%s'"), "file_params");
        return;
    }

    // Проверка целей нагревателей
    cJSON *bed_target = cJSON_GetObjectItemCaseSensitive(heater_bed, "target");
    cJSON *extruder_target = cJSON_GetObjectItemCaseSensitive(extruder, "target");
    cJSON *extruder1_target = cJSON_GetObjectItemCaseSensitive(extruder1, "target");
    cJSON *extruder2_target = cJSON_GetObjectItemCaseSensitive(extruder2, "target");
    cJSON *extruder3_target = cJSON_GetObjectItemCaseSensitive(extruder3, "target");

    if (!bed_target || !cJSON_IsNumber(bed_target) ||
        !extruder_target || !cJSON_IsNumber(extruder_target) ||
        !extruder1_target || !cJSON_IsNumber(extruder1_target) ||
        !extruder2_target || !cJSON_IsNumber(extruder2_target) ||
        !extruder3_target || !cJSON_IsNumber(extruder3_target)
       ) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Отсутствуют или неверные '%s'"), "target");
        return;
    }
    if (!cJSON_AddNumberToObject(result, "bed_target", bed_target->valuedouble) ||
        !cJSON_AddNumberToObject(result, "extruder_target", extruder_target->valuedouble) ||
        !cJSON_AddNumberToObject(result, "extruder1_target", extruder1_target->valuedouble) ||
        !cJSON_AddNumberToObject(result, "extruder2_target", extruder2_target->valuedouble) ||
        !cJSON_AddNumberToObject(result, "extruder3_target", extruder3_target->valuedouble)
       ) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Ошибка добавления '%s'"), "target");
        return;
    }

    // Проверка скорости вентилятора
    cJSON *fan_speed = cJSON_GetObjectItemCaseSensitive(fan, "speed");
    if (!fan_speed || !cJSON_IsNumber(fan_speed)) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Отсутствует или неверная скорость вентилятора"));
        return;
    }
    if (!cJSON_AddNumberToObject(result, "fan_speed", fan_speed->valuedouble)) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Ошибка добавления '%s'"), "fan_speed");
        return;
    }

    cJSON *chamber_fan_speed = cJSON_GetObjectItemCaseSensitive(chamber_fan, "speed");
    if (!chamber_fan_speed || !cJSON_IsNumber(chamber_fan_speed)) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Отсутствует или неверная скорость вентилятора"));
        return;
    }
    if (!cJSON_AddNumberToObject(result, "chamber_fan_speed", chamber_fan_speed->valuedouble)) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Ошибка добавления '%s'"), "chamber_fan_speed");
        return;
    }

    cJSON *chamber_cool_fan_speed = cJSON_GetObjectItemCaseSensitive(chamber_cool_fan, "speed");
    if (!chamber_cool_fan_speed || !cJSON_IsNumber(chamber_cool_fan_speed)) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Отсутствует или неверная скорость вентилятора"));
        return;
    }
    if (!cJSON_AddNumberToObject(result, "chamber_cool_fan_speed", chamber_cool_fan_speed->valuedouble)) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Ошибка добавления '%s'"), "chamber_cool_fan_speed");
        return;
    }

    // Проверка коэффициентов
    cJSON *ef = cJSON_GetObjectItemCaseSensitive(gcode_move, "extrude_factor");
    cJSON *sf = cJSON_GetObjectItemCaseSensitive(gcode_move, "speed_factor");
    if (!ef || !cJSON_IsNumber(ef) || !sf || !cJSON_IsNumber(sf)) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Отсутствуют или неверные '%s'"), "extrude_factor'/'speed_factor");
        return;
    }
    if (!cJSON_AddNumberToObject(result, "extrude_factor", ef->valuedouble) ||
        !cJSON_AddNumberToObject(result, "speed_factor", sf->valuedouble)) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Ошибка добавления '%s'"), "extrude_factor'/'speed_factor");
        return;
    }

    // Проверка профиля сетки стола
    cJSON *profile = cJSON_GetObjectItemCaseSensitive(bed_mesh, "profile_name");
    if (!profile || !cJSON_IsString(profile)) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Отсутствует или неверный '%s'"), "profile_name");
        return;
    }
    if (!cJSON_AddStringToObject(result, "bed_mesh_profile", profile->valuestring)) {
        cJSON_Delete(result);
        printlog(log_file, _lang("Ошибка добавления '%s'"), "bed_mesh_profile");
        return;
    }

    save_to_file(result, filename);
    cJSON_Delete(print_snapshot);
    print_snapshot = result;
}


void* writer_thread(void* arg) {
    // Отправляем запрос
    const char terminator = '\x03';

    while (1) {
        if (stop == 0) {
            if (str_request==NULL)
                return NULL;
            pthread_mutex_lock(&sock_mutex); // Блокируем доступ
            if (send(sockfd, str_request, strlen(str_request), 0) == -1 || send(sockfd, &terminator, 1, 0) == -1) {
                perror(_lang("Ошибка отправки\n"));
                close(sockfd);
                pthread_mutex_unlock(&sock_mutex); // Снимаем блокировку
                return NULL;
            }
            pthread_mutex_unlock(&sock_mutex); // Снимаем блокировку
        }
        sleep(1);
    }

    return NULL;
}

void check_state(char *str, FILE *log_file, char* json_file, char* mesh_file) {
    // Проверка статуса "standby" (7 символов)
    if (strlen(str) == 7 && strncmp(str, "standby", 7) == 0) {
        printlog(log_file, _lang("Принтер в ожидании"));
        cJSON_Delete(print_snapshot);
        print_snapshot = NULL;
        stop = 1;
        use_mesh = 0;
        return;
    }
    // Проверка статуса "printing" (8 символов)
    if (strlen(str) == 8 && strncmp(str, "printing", 8) == 0) {
        printlog(log_file, _lang("Принтер печатает"));
        stop = 0;
        use_mesh = 1;
        return;
    }
    // Проверка статуса "paused" (6 символов)
    if (strlen(str) == 6 && strncmp(str, "paused", 6) == 0) {
        printlog(log_file, _lang("Принтер на паузе"));
        stop = 0;
        use_mesh = 1;
        return;
    }
    // Проверка статуса "complete" (8 символов)
    if (strlen(str) == 8 && strncmp(str, "complete", 8) == 0) {
        printlog(log_file, _lang("Печать завершена"));
        cJSON_Delete(print_snapshot);
        print_snapshot = NULL;
        stop = 1;
        use_mesh = 0;
        unlink(json_file);
        unlink(mesh_file);
        return;
    }
    // Проверка статуса "cancelled" (9 символов)
    if (strlen(str) == 9 && strncmp(str, "cancelled", 9) == 0) {
        printlog(log_file, _lang("Печать отменена"));
        cJSON_Delete(print_snapshot);
        print_snapshot = NULL;
        stop = 1;
        use_mesh = 0;
        unlink(json_file);
        unlink(mesh_file);
        return;
    }
    // Проверка статуса "error" (5 символов)
    if (strlen(str) == 5 && strncmp(str, "error", 5) == 0) {
        printlog(log_file, _lang("Ошибка печати"));
        stop = 1;
        use_mesh = 1;
        return;
    }
}

void send_bed_mesh_query(int sockfd) {
    cJSON *request = cJSON_CreateObject();
    cJSON_AddNumberToObject(request, "id", 4);
    cJSON_AddStringToObject(request, "method", "objects/query");
    cJSON *params = cJSON_CreateObject();
    cJSON *objects = cJSON_CreateObject();
    cJSON *bed_mesh_array = cJSON_CreateArray();
    cJSON_AddItemToArray(bed_mesh_array, cJSON_CreateString("profile_name"));
    cJSON_AddItemToArray(bed_mesh_array, cJSON_CreateString("profiles"));
    cJSON_AddItemToObject(objects, "bed_mesh", bed_mesh_array);
    cJSON_AddItemToObject(params, "objects", objects);
    cJSON_AddItemToObject(request, "params", params);
    char *json_str = cJSON_PrintUnformatted(request);
    if (json_str) {
        pthread_mutex_lock(&sock_mutex); // Блокируем доступ
        send(sockfd, json_str, strlen(json_str), 0);
        send(sockfd, "\x03", 1, 0);
        pthread_mutex_unlock(&sock_mutex); // Снимаем блокировку
        free(json_str);
    }
    cJSON_Delete(request);
}

void save_bed_mesh_to_file(const char *profile_name, cJSON *points, cJSON *mesh_params, char *mesh_file) {
    FILE *file = fopen(mesh_file, "w");
    if (!file) {
        perror(_lang("Не удалось открыть файл"));
        return;
    }

    fprintf(file, "#*#\n");
    fprintf(file, "#*# [bed_mesh %s]\n", profile_name);
    fprintf(file, "#*# version = 1\n");
    fprintf(file, "#*# points =\n");

    // Вывод точек
    cJSON *row;
    cJSON_ArrayForEach(row, points) {
        fprintf(file, "#*# \t");
        cJSON *point;
        int first = 1;
        cJSON_ArrayForEach(point, row) {
            if (!first) fprintf(file, ", ");
            fprintf(file, "%.6f", point->valuedouble);
            first = 0;
        }
        fprintf(file, "\n");
    }

    // Вывод параметров
    cJSON *min_x = cJSON_GetObjectItemCaseSensitive(mesh_params, "min_x");
    cJSON *max_x = cJSON_GetObjectItemCaseSensitive(mesh_params, "max_x");
    cJSON *min_y = cJSON_GetObjectItemCaseSensitive(mesh_params, "min_y");
    cJSON *max_y = cJSON_GetObjectItemCaseSensitive(mesh_params, "max_y");
    cJSON *x_count = cJSON_GetObjectItemCaseSensitive(mesh_params, "x_count");
    cJSON *y_count = cJSON_GetObjectItemCaseSensitive(mesh_params, "y_count");
    cJSON *mesh_x_pps = cJSON_GetObjectItemCaseSensitive(mesh_params, "mesh_x_pps");
    cJSON *mesh_y_pps = cJSON_GetObjectItemCaseSensitive(mesh_params, "mesh_y_pps");
    cJSON *algo = cJSON_GetObjectItemCaseSensitive(mesh_params, "algo");
    cJSON *tension = cJSON_GetObjectItemCaseSensitive(mesh_params, "tension");

    #define PRINT_PARAM(name, format) \
        if (name) fprintf(file, "#*# " #name " = " format "\n", name->valuedouble)
    #define PRINT_INT_PARAM(name) \
        if (name) fprintf(file, "#*# " #name " = %d\n", name->valueint)
    #define PRINT_STRING_PARAM(name) \
        if (name) fprintf(file, "#*# " #name " = %s\n", name->valuestring)

    PRINT_PARAM(min_x, "%.1f");
    PRINT_PARAM(max_x, "%.1f");
    PRINT_PARAM(min_y, "%.1f");
    PRINT_PARAM(max_y, "%.1f");
    PRINT_INT_PARAM(x_count);
    PRINT_INT_PARAM(y_count);
    PRINT_INT_PARAM(mesh_x_pps);
    PRINT_INT_PARAM(mesh_y_pps);
    PRINT_STRING_PARAM(algo);
    PRINT_PARAM(tension, "%.15f");

    #undef PRINT_PARAM
    #undef PRINT_INT_PARAM
    #undef PRINT_STRING_PARAM

    fclose(file);
}


// Функция для сохранения данных в файл
void save_to_file(cJSON *data, const char *filename) {
    FILE *file = fopen(filename, "w");
    if (!file) {
        perror(_lang("Не удалось открыть файл для записи"));
        return;
    }

    char *json_str = cJSON_PrintUnformatted(data);
    if (json_str) {
        fprintf(file, "%s", json_str);
        free(json_str);
    }

    fflush(file); // Сброс буфера в ядро

    int fd = fileno(file); // Получаем дескриптор
    fsync(fd); // Принудительная запись на диск
    fclose(file);
}

#define LEN_SAVE 6
#define LEN_NOT_SAVE 10
int main(int argc, char *argv[]) {
    struct sockaddr_un addr;
    char buffer[BUFFER_SIZE];
    char *acc = NULL;          // накопитель потока (сообщения разделены 0x03)
    size_t acc_len = 0, acc_cap = 0;
    pthread_t writer;

    char *socket_path = "/tmp/uds";
    char *log_dir = "/opt/config/mod_data/log/";
    char *json_file = "/opt/config/mod_data/klipper_data.json";
    char *mesh_file = "/opt/config/mod_data/mesh_data.cfg";
    static char last_profile[256] = "";

    int save_flag = 1;
    int start_daemon = 1;

    // Обработка аргументов
    for (int i = 1; i < argc; i++) {
        size_t len = strlen(argv[i]);

        if (len == LEN_NOT_SAVE && strncmp(argv[i], "--not-save", LEN_NOT_SAVE) == 0) {
            save_flag = 0;
        } else if (len == LEN_SAVE && strncmp(argv[i], "--save", LEN_SAVE) == 0) {
            save_flag = 1;
        } else if (len == 2 && strncmp(argv[i], "-f", 2) == 0) {
            start_daemon = 0;
        } else if (len == 4 && strncmp(argv[i], "--en", 4) == 0) {
            en = 1;
        } else if (len == 4 && strncmp(argv[i], "--zh", 4) == 0) {
            en = 1;
        } else if (len == 4 && strncmp(argv[i], "--ja", 4) == 0) {
            en = 1;
        } else if (len == 4 && strncmp(argv[i], "--ko", 4) == 0) {
            en = 1;
        } else if (len == 4 && strncmp(argv[i], "--de", 4) == 0) {
            en = 1;
        } else if (len == 4 && strncmp(argv[i], "--fr", 4) == 0) {
            en = 1;
        } else if (len == 4 && strncmp(argv[i], "--it", 4) == 0) {
            en = 1;
        } else if (len == 4 && strncmp(argv[i], "--es", 4) == 0) {
            en = 1;
        } else if (len == 4 && strncmp(argv[i], "--cs", 4) == 0) {
            en = 1;
        } else if (len == 4 && strncmp(argv[i], "--pt", 4) == 0) {
            en = 1;
        } else if (len == 4 && strncmp(argv[i], "--tr", 4) == 0) {
            en = 1;
        } else if (len == 4 && strncmp(argv[i], "--ru", 4) == 0) {
            en = 0;
        } else if (len == 8 && strncmp(argv[i], "--socket", 8) == 0) {
            if (i + 1 < argc) {
                socket_path = argv[i+1];
                i++; // Пропускаем следующий аргумент
            } else {
                printf(_lang("Ошибка: Для опции --socket требуется путь\n"));
                exit(EXIT_FAILURE);
            }
        } else if (len == 5 && strncmp(argv[i], "--log", 5) == 0) {
            if (i + 1 < argc) {
                log_dir = argv[i+1];
                i++;
            } else {
                printf(_lang("Ошибка: Для опции --log требуется путь\n"));
                exit(EXIT_FAILURE);
            }
        } else if (len == 11 && strncmp(argv[i], "--save-json", 11) == 0) {
            if (i + 1 < argc) {
                json_file = argv[i+1];
                i++;
            } else {
                printf(_lang("Ошибка: Для опции --save-json требуется путь\n"));
                exit(EXIT_FAILURE);
            }
        } else if (len == 11 && strncmp(argv[i], "--save-mesh", 11) == 0) {
            if (i + 1 < argc) {
                json_file = argv[i+1];
                i++;
            } else {
                printf(_lang("Ошибка: Для опции --save-mesh требуется путь\n"));
                exit(EXIT_FAILURE);
            }
        } else {
            printf(_lang("Использование: %s \n"), argv[0]);
            printf(_lang("Опции:\n"));
            printf(      "  --ru        Russian language\n");
            printf(      "  --en        English language\n");
            printf(_lang("  --help      Показать эту справку\n"));
            printf(_lang("  --save      Сохранять данные печати\n"));
            printf(_lang("  --not-save  Отключить сохранение\n"));
            printf(_lang("  -f          Запустить в режиме не демона\n"));
            printf(_lang("  --socket <path> Указать путь к сокету (%s)\n"), socket_path);
            printf(_lang("  --log <file>    Указать путь к каталогу логов (%s)\n"), log_dir);
            printf(_lang("  --save-json <file> Указать путь к JSON-файлу (%s)\n"), json_file);
            printf(_lang("  --save-mesh <file> Указать путь к MESH-файлу (%s)\n"), mesh_file);
            exit(EXIT_SUCCESS);
        }
    }

    // Управление файлами логов при старте программы
    FILE *log_file = manage_log_files(log_dir);

    if (!log_file) {
        printf(_lang("Ошибка: Не удалось открыть файл логов."));
        exit(EXIT_FAILURE);
    }

    // Отключаем буферизацию для файла логов
    setvbuf(log_file, NULL, _IONBF, 0);

    if (start_daemon == 1) {
        // Перевод программы в режим демона
        pid_t pid = fork();
        if (pid < 0) {
            perror("fork");
            exit(EXIT_FAILURE);
        }
        if (pid > 0) {
            // Родительский процесс завершается
            exit(EXIT_SUCCESS);
        }

        // Создаем новую сессию
        if (setsid() < 0) {
            perror("setsid");
            exit(EXIT_FAILURE);
        }

        // Изменяем рабочую директорию на корневую
        if (chdir("/") < 0) {
            perror("chdir");
            exit(EXIT_FAILURE);
        }

        // Сбрасываем маску режима создания файлов
        umask(0);

        // Закрываем стандартные файловые дескрипторы
        close(STDIN_FILENO);
        close(STDOUT_FILENO);
        close(STDERR_FILENO);
    }

    if (save_flag == 1) {
        memset(&writer, 0, sizeof(pthread_t));
        create_json_request();

        // Создаем поток для записи данных
        if (pthread_create(&writer, NULL, writer_thread, NULL) != 0) {
            printlog(log_file, _lang("Ошибка создания потока записи. Попытка переподключения через %d секунд..."), RECONNECT_DELAY);
            close(sockfd);
        }

        printlog(log_file, _lang("Программа запущена в режиме записи данных восстановления."));
    }
    else
        printlog(log_file, _lang("Программа запущена без записи данных восстановления."));



    // Бесконечный цикл для переподключения
    while (1) {
        // Создаем сокет
        sockfd = socket(AF_UNIX, SOCK_STREAM, 0);
        if (sockfd < 0) {
            printlog(log_file, _lang("Ошибка: Не удалось создать сокет."));
            sleep(RECONNECT_DELAY);
            continue;
        }

        memset(&addr, 0, sizeof(addr));
        addr.sun_family = AF_UNIX;
        strncpy(addr.sun_path, socket_path, sizeof(addr.sun_path) - 1);

        // Подключаемся к Unix-сокету
        if (connect(sockfd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
            printlog(log_file, _lang("Ошибка: Не удалось подключиться к сокету %s. Попытка переподключения через %d секунд..."), socket_path, RECONNECT_DELAY);
            stop = 1;
            close(sockfd);

            run_debug(log_file);

            sleep(RECONNECT_DELAY);
            continue;
        }

        printlog(log_file, _lang("Подключение установлено. Отправляю запрос на подписку..."));

        const char *subscribe_msg = "{\"id\":1,\"method\":\"gcode/subscribe_output\",\"params\":{\"response_template\":{\"key\":1945}}}\x03";

        if (write(sockfd, subscribe_msg, strlen(subscribe_msg)) < 0) {
            printlog(log_file, _lang("Ошибка: Не удалось отправить запрос на подписку. Попытка переподключения через %d секунд..."), RECONNECT_DELAY);
            close(sockfd);
            stop = 1;

            run_debug(log_file);

            sleep(RECONNECT_DELAY);
            continue;
        }

        if (save_flag == 1) {
            const char *subscribe_msg2 = "{\"id\":2,\"method\":\"objects/subscribe\",\"params\":{\"objects\":{\"print_stats\":[\"state\"]}}}\x03";

            if (write(sockfd, subscribe_msg2, strlen(subscribe_msg2)) < 0) {
                printlog(log_file, _lang("Ошибка: Не удалось отправить запрос на подписку. Попытка переподключения через %d секунд..."), RECONNECT_DELAY);
                close(sockfd);
                stop = 1;

                run_debug(log_file);

                sleep(RECONNECT_DELAY);
                continue;
            }
        }

        acc_len = 0; // сбрасываем остатки от предыдущего соединения

        printlog(log_file, _lang("Подписка выполнена. Ожидаю сообщения..."));

        // Цикл чтения сообщений
        while (1) {
            // Читаем, пока в накопителе нет хотя бы одного полного сообщения (до 0x03)
            char *eot = NULL;
            int rd_err = 0;
            while (acc_len == 0 || (eot = memchr(acc, 0x03, acc_len)) == NULL) {
                ssize_t bytes_read = read(sockfd, buffer, sizeof(buffer));
                if (bytes_read < 0) {
                    printlog(log_file, _lang("Ошибка: Не удалось прочитать данные из сокета."));
                    rd_err = 1;
                    break;
                }
                if (bytes_read == 0) {
                    printlog(log_file, _lang("Соединение закрыто сервером."));
                    rd_err = 1;
                    break;
                }
                if (acc_len + bytes_read >= ACC_MAX) {
                    // Нет разделителя слишком долго - мусор, сбрасываем накопитель
                    printlog(log_file, "Receive buffer overflow, dropping %zu bytes", acc_len);
                    acc_len = 0;
                }
                if (acc_len + bytes_read + 1 > acc_cap) {
                    size_t new_cap = acc_len + bytes_read + 1 + 4096;
                    char *tmp = realloc(acc, new_cap);
                    if (!tmp) {
                        printlog(log_file, "Out of memory");
                        rd_err = 1;
                        break;
                    }
                    acc = tmp;
                    acc_cap = new_cap;
                }
                memcpy(acc + acc_len, buffer, bytes_read);
                acc_len += bytes_read;
            }
            if (rd_err) {
                stop = 1;
                break;
            }

            // Отрезаем одно сообщение, остаток оставляем в накопителе
            *eot = '\0';
            size_t consumed = (size_t)(eot - acc) + 1;
            cJSON *root = cJSON_Parse(acc);
            memmove(acc, acc + consumed, acc_len - consumed);
            acc_len -= consumed;
            if (acc_len == 0 && acc_cap > ACC_KEEP) {
                // После редкого большого сообщения возвращаем память системе
                free(acc);
                acc = NULL;
                acc_cap = 0;
            }
            if (!root) {
                continue;
            }

            // Обработка карты стола
            cJSON *id = cJSON_GetObjectItemCaseSensitive(root, "id");
            if (use_mesh == 1 && id && cJSON_IsNumber(id) && id->valueint == 4) {
                cJSON *result = cJSON_GetObjectItemCaseSensitive(root, "result");
                if (result) {
                    cJSON *status = cJSON_GetObjectItemCaseSensitive(result, "status");
                    if (status) {
                        cJSON *bed_mesh = cJSON_GetObjectItemCaseSensitive(status, "bed_mesh");
                        if (bed_mesh) {
                            cJSON *profile_name = cJSON_GetObjectItemCaseSensitive(bed_mesh, "profile_name");
                            cJSON *profiles = cJSON_GetObjectItemCaseSensitive(bed_mesh, "profiles");
                            if (profile_name && cJSON_IsString(profile_name) &&
                                profiles && cJSON_IsObject(profiles)) {

                                cJSON *current_profile = cJSON_GetObjectItemCaseSensitive(
                                    profiles, profile_name->valuestring);

                                if (current_profile) {
                                    cJSON *points = cJSON_GetObjectItemCaseSensitive(current_profile, "points");
                                    cJSON *mesh_params = cJSON_GetObjectItemCaseSensitive(current_profile, "mesh_params");

                                    if (points && cJSON_IsArray(points) &&
                                        mesh_params && cJSON_IsObject(mesh_params)) {

                                        save_bed_mesh_to_file(profile_name->valuestring,
                                                             points, mesh_params, mesh_file);
                                        printlog(log_file, _lang("Сохранена карта стола: %s"),
                                                 profile_name->valuestring);
                                    }
                                }
                            }
                        }
                    }
                }
            }

            // Если есть поле params
            cJSON *params = cJSON_GetObjectItemCaseSensitive(root, "params");
            if (cJSON_IsObject(params)) {
                // Если это текстовое сообщение
                cJSON *response = cJSON_GetObjectItemCaseSensitive(params, "response");
                if (cJSON_IsString(response)) {
                    char final_output[BUFFER_SIZE];
                    process_newlines_and_spaces(response->valuestring, final_output);

                    // Выводим сообщение с временем и миллисекундами
                    printlog(log_file, "%s", final_output);
                } else {
                    cJSON *status = cJSON_GetObjectItemCaseSensitive(params, "status");
                    if (cJSON_IsObject(status)) {
                        cJSON *print_stats = cJSON_GetObjectItemCaseSensitive(status, "print_stats");
                        if (cJSON_IsObject(print_stats)) {
                            cJSON *state = cJSON_GetObjectItemCaseSensitive(print_stats, "state");
                            if (cJSON_IsString(state)) {
                                check_state(state->valuestring, log_file, json_file, mesh_file);
                            }
                        }
                    }
                }
            } else {
                // Если есть поле result
                cJSON *result = cJSON_GetObjectItemCaseSensitive(root, "result");
                if (cJSON_IsObject(result)) {
                    cJSON *status = cJSON_GetObjectItemCaseSensitive(result, "status");
                    if (cJSON_IsObject(status)) {
                        cJSON *print_stats = cJSON_GetObjectItemCaseSensitive(status, "print_stats");
                        if (cJSON_IsObject(print_stats)) {
                            cJSON *state = cJSON_GetObjectItemCaseSensitive(print_stats, "state");
                            if (cJSON_IsString(state)) {
                                cJSON *virtual_sdcard = cJSON_GetObjectItemCaseSensitive(status, "virtual_sdcard");
                                if (cJSON_IsObject(virtual_sdcard) && strlen(state->valuestring) == 8 && strncmp(state->valuestring, "printing", 8) == 0 && stop == 0) {
                                    create_result(status, log_file, json_file);
                                } else if (cJSON_IsObject(virtual_sdcard) && strcmp(state->valuestring, "paused") == 0 && stop == 0) {
                                    // На паузе обновляем только кинематическую высоту.
                                    cJSON *z = cJSON_GetArrayItem(cJSON_GetObjectItem(cJSON_GetObjectItem(status, "toolhead"), "position"), 2);
                                    if (print_snapshot && cJSON_IsNumber(z)) {
                                        cJSON_DeleteItemFromObject(print_snapshot, "pause_z");
                                        cJSON_AddNumberToObject(print_snapshot, "pause_z", z->valuedouble);
                                        save_to_file(print_snapshot, json_file);
                                    }
                                } else {
                                    check_state(state->valuestring, log_file, json_file, mesh_file);
                                }
                            }
                        }

                        // Новая обработка bed_mesh
                        cJSON *bed_mesh = cJSON_GetObjectItemCaseSensitive(status, "bed_mesh");
                        if (use_mesh == 1 && bed_mesh) {
                            cJSON *profile = cJSON_GetObjectItemCaseSensitive(bed_mesh, "profile_name");

                            if (profile && cJSON_IsString(profile) &&
                                strlen(profile->valuestring) != 0 &&
                                strcmp(profile->valuestring, last_profile) != 0) {
                                    strncpy(last_profile, profile->valuestring, sizeof(last_profile)-1);
                                    send_bed_mesh_query(sockfd); // Отправляем запрос на получение полных данных
                                }
                        }
                    }
                }
            }
            cJSON_Delete(root);
        }

        // Закрываем сокет и ждем перед повторным подключением
        stop = 1;
        use_mesh = 0;
        last_profile[0] = '\0';
        close(sockfd);
        printlog(log_file, _lang("\nПопытка переподключения через %d секунд..."), RECONNECT_DELAY);

        run_debug(log_file);

        sleep(RECONNECT_DELAY);
    }

    // Закрываем файл логов
    //cJSON_Delete(request); // Освобождаем память после создания строки запроса
    if (str_request != NULL) {
        free(str_request);
        str_request=NULL;
    }
    fclose(log_file);
    return 0;


    return EXIT_SUCCESS;
}
