const { Pool } = require('pg');
const { SNSClient, PublishCommand } = require('@aws-sdk/client-sns');

const pool = new Pool({ 
    connectionString: process.env.DATABASE_URL,
    ssl: { rejectUnauthorized: false }
});
const snsClient = new SNSClient({ region: process.env.AWS_REGION });

const publishEvent = async (type, message, data) => {
    if (!process.env.SNS_TOPIC_ARN) return;
    await snsClient.send(new PublishCommand({
        TopicArn: process.env.SNS_TOPIC_ARN,
        Message: JSON.stringify({ type, message, data }),
        MessageAttributes: { // <-- Added for SNS Filter Policy
            "type": {
                DataType: "String",
                StringValue: type
            }
        }
    }));
};

exports.handler = async (event) => {
    // 1. Handle SQS Batch (Async Writes from BFF)
    if (event.Records && event.Records.length > 0) {
        for (const record of event.Records) {
            try {
                const snsEnvelope = JSON.parse(record.body); 
                const payload = typeof snsEnvelope.Message === 'string' ? JSON.parse(snsEnvelope.Message) : snsEnvelope.Message;
                await handleAction(payload.action, payload.data);
            } catch (error) {
                console.error("SQS Processing Error:", error);
                throw error;
            }
        }
        return { statusCode: 200, body: 'SQS Records processed' };
    }

    // 2. Handle Direct Invocation (Sync Reads from BFF)
    const body = typeof event.body === 'string' ? JSON.parse(event.body) : event;
    try {
        return await handleAction(body.action, body);
    } catch (error) {
        console.error("Direct Invocation Error:", error);
        return { statusCode: 500, body: JSON.stringify({ error: error.message }) };
    }
};

async function handleAction(action, data) {
    switch (action) {
        case 'ADMIN_LIST_COURSES':
            const allCourses = await pool.query('SELECT * FROM courses ORDER BY created_at DESC');
            return { statusCode: 200, body: JSON.stringify(allCourses.rows) };

        case 'ADMIN_GET_COURSE':
            const course = await pool.query('SELECT * FROM courses WHERE id = $1', [data.courseId]);
            if (course.rows.length === 0) return { statusCode: 404, body: JSON.stringify({ error: "Course not found" }) };
            return { statusCode: 200, body: JSON.stringify(course.rows[0]) };

        case 'ADMIN_CREATE_COURSE':
            const newCourse = await pool.query(
                'INSERT INTO courses(name, description, teacher_id, created_at) VALUES($1, $2, $3, NOW()) RETURNING *',
                [data.name, data.description, data.teacherId]
            );
            await publishEvent('COURSE_CREATED', `New course created: ${newCourse.rows[0].name}`, newCourse.rows[0]);
            return { statusCode: 201, body: JSON.stringify(newCourse.rows[0]) };

        case 'ADMIN_ASSIGN_TEACHER':
            const updated = await pool.query(
                'UPDATE courses SET teacher_id = $1 WHERE id = $2 RETURNING *',
                [data.teacherId, data.courseId]
            );
            await publishEvent('TEACHER_ASSIGNED', `Teacher assigned to course ID: ${data.courseId}`, updated.rows[0]);
            return { statusCode: 200, body: JSON.stringify(updated.rows[0]) };

        case 'ADMIN_DELETE_COURSE':
            await pool.query('DELETE FROM courses WHERE id = $1', [data.courseId]);
            await publishEvent('COURSE_DELETED', `Course deleted ID: ${data.courseId}`, { courseId: data.courseId });
            return { statusCode: 204, body: '' };

        case 'TEACHER_GET_COURSES':
            const teacherCourses = await pool.query('SELECT * FROM courses WHERE teacher_id = $1', [data.teacherId]);
            return { statusCode: 200, body: JSON.stringify(teacherCourses.rows) };

        case 'STUDENT_GET_AVAILABLE':
            const available = await pool.query(
                'SELECT * FROM courses WHERE id NOT IN (SELECT course_id FROM enrollments WHERE student_id = $1)',
                [data.studentId]
            );
            return { statusCode: 200, body: JSON.stringify(available.rows) };
        case 'ADMIN_UPDATE_COURSE_PRICE':
            const updatedPrice = await pool.query(
                'UPDATE courses SET price = $1 WHERE id = $2 RETURNING *',
                [data.price, data.courseId]
            );
            await publishEvent(
                    'COURSE_PRICE_UPDATED', 
                    `El precio del curso "${updatedPrice.rows[0].name}" (ID: ${data.courseId}) ha cambiado a $${data.price} CLP.`, 
                    { 
                        courseId: data.courseId, 
                        courseName: updatedPrice.rows[0].name,
                        newPrice: data.price 
                    }
                );
            return { statusCode: 200, body: JSON.stringify(updatedPrice.rows[0]) };

        default:
            throw new Error(`Unknown action: ${action}`);
    }
}